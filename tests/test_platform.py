"""Comprehensive unit & local end-to-end integration test suite for the Media Reference Lakehouse MVP."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from src.run_e2e_workflow import run_complete_verification
from src.config import BRONZE_TABLES, GOLD_TABLES, SILVER_TABLES, PlatformConfig
from src.data_generator import generate_all_sample_batches
from src.dq_engine import resolve_hierarchy
from src.pipeline import MediaLakehousePipeline, trace_record_lineage
from src.remediation import ControlledRemediationEngine
from src.storage import TABLE_SCHEMAS, LakehouseStorage


def test_catalog_strictly_enforced_to_amit_kundu() -> None:
    cfg = PlatformConfig(backend_mode="sqlite")
    assert cfg.catalog == "amit_kundu"
    with pytest.raises(ValueError, match="amit_kundu"):
        PlatformConfig(catalog="main", backend_mode="sqlite")


def test_medallion_three_schema_routing_in_amit_kundu() -> None:
    cfg = PlatformConfig(backend_mode="databricks")
    assert cfg.medallion_schemas == ("bronze", "silver", "gold")
    assert cfg.volume_root == "/Volumes/amit_kundu/bronze/raw_landing"
    assert set(TABLE_SCHEMAS.keys()) == (BRONZE_TABLES | SILVER_TABLES | GOLD_TABLES)

    for tname in BRONZE_TABLES:
        assert cfg.fq_table(tname) == f"amit_kundu.bronze.{tname}"
    for tname in SILVER_TABLES:
        assert cfg.fq_table(tname) == f"amit_kundu.silver.{tname}"
    for tname in GOLD_TABLES:
        assert cfg.fq_table(tname) == f"amit_kundu.gold.{tname}"

    storage = LakehouseStorage(cfg)
    assert storage.table_ref("bronze_partner_events") == "`amit_kundu`.`bronze`.`bronze_partner_events`"
    assert storage.table_ref("meta_dq_rules") == "`amit_kundu`.`silver`.`meta_dq_rules`"
    assert storage.table_ref("silver_quarantine_exceptions") == "`amit_kundu`.`silver`.`silver_quarantine_exceptions`"
    assert storage.table_ref("gold_media_ops_curated") == "`amit_kundu`.`gold`.`gold_media_ops_curated`"
    assert storage.table_ref("governance_approval_audit") == "`amit_kundu`.`gold`.`governance_approval_audit`"


def test_dq_rules_cover_all_five_dimensions_and_four_failure_categories() -> None:
    cfg = PlatformConfig(backend_mode="sqlite")
    dq = cfg.load_dq_config()
    dims = {r["dimension"] for r in dq["rules"]}
    cats = {r["failure_category"] for r in dq["rules"]}
    assert dims == {"SCHEMA", "COMPLETENESS", "UNIQUENESS", "FRESHNESS", "RECONCILIATION"}
    assert cats == {
        "TRANSIENT_TECHNICAL",
        "SOURCE_DATA_DEFECT",
        "SCHEMA_EVOLUTION",
        "DOWNSTREAM_DEPENDENCY",
    }


def test_hierarchy_cycle_and_orphan_detection() -> None:
    sample_nodes = [
        {"code": "ROOT", "parent": "", "name": "Root"},
        {"code": "A", "parent": "B", "name": "Node A"},
        {"code": "B", "parent": "A", "name": "Node B"},
        {"code": "CHILD_OF_CYCLE", "parent": "B", "name": "Child of Cycle"},
        {"code": "ORPHAN_BRANCH", "parent": "MISSING_99", "name": "Orphan"},
        {"code": "VALID_LEAF", "parent": "ROOT", "name": "Valid Leaf"},
    ]
    res = resolve_hierarchy(sample_nodes, "code", "parent", "name")
    assert res["ROOT"].is_valid is True
    assert res["VALID_LEAF"].is_valid is True
    assert res["VALID_LEAF"].full_path == "ROOT > VALID_LEAF"

    assert res["A"].is_valid is False and "HIERARCHY_CYCLE" in res["A"].issue
    assert res["B"].is_valid is False and "HIERARCHY_CYCLE" in res["B"].issue
    assert res["CHILD_OF_CYCLE"].is_valid is False and "HIERARCHY_CYCLE" in res["CHILD_OF_CYCLE"].issue
    assert res["ORPHAN_BRANCH"].is_valid is False and "ORPHAN_PARENT" in res["ORPHAN_BRANCH"].issue


def test_end_to_end_pipeline_idempotency_ds_ai_and_governance_gates(tmp_path: Path) -> None:
    db_path = tmp_path / "test_lakehouse.db"
    batches_dir = tmp_path / "batches"
    manifests = generate_all_sample_batches(batches_dir)
    assert manifests["batch_001_happy"].event_count == 300
    assert manifests["batch_002_fault"].event_count == 320

    cfg = PlatformConfig(
        backend_mode="sqlite",
        sqlite_path=db_path,
        sample_batches_dir=batches_dir,
    )
    storage = LakehouseStorage(cfg)
    pipeline = MediaLakehousePipeline(cfg, storage)
    remed = ControlledRemediationEngine(cfg, storage)

    pipeline.bootstrap(reset=True)

    # 1. Run 1 — Happy Path
    r1 = pipeline.run_batch("batch_001_happy", allow_live_llm=False)
    assert r1["status"] == "SUCCESS"
    rec1 = r1["reconciliation"]
    assert rec1["bronze_ingested_count"] == 300
    assert rec1["silver_valid_count"] == 292
    assert rec1["silver_dedup_dropped_count"] == 8
    assert rec1["silver_quarantined_count"] == 0
    assert rec1["row_conservation_balanced"] is True
    assert rec1["financial_conservation_balanced"] is True
    assert r1["batch_anomaly"]["is_anomalous"] is False

    # 2. Run 1b — Idempotent Retry on batch_001_happy
    r1_retry = pipeline.run_batch("batch_001_happy", allow_live_llm=False)
    assert r1_retry["status"] == "IDEMPOTENT_NOOP"
    assert r1_retry["idempotent_skipped"] == 300
    gold_cnt = int(storage.query_df("SELECT COUNT(*) AS c FROM gold_media_ops_curated").iloc[0]["c"])
    assert gold_cnt == 292

    # 3. Run 2 — Controlled Fault Injection
    r2 = pipeline.run_batch("batch_002_fault", allow_live_llm=False)
    assert r2["status"] == "COMPLETED_WITH_QUARANTINE"
    rec2 = r2["reconciliation"]
    assert rec2["bronze_ingested_count"] == 320
    assert rec2["silver_valid_count"] == 246  # 210 clean + 18 additive schema drift + 18 delayed valid
    assert rec2["silver_dedup_dropped_count"] == 28
    assert rec2["silver_quarantined_count"] == 46  # 14 unmapped code + 10 broken hierarchy + 22 source defects
    assert rec2["row_conservation_balanced"] is True
    assert rec2["financial_conservation_balanced"] is True
    assert r2["batch_anomaly"]["is_anomalous"] is True

    # 4. Quantitative DS Risk Model Validation
    ds_val = r2["ds_validation"]
    assert ds_val["evaluated_records"] == 46
    assert ds_val["precision_score"] >= 0.85
    assert ds_val["recall_score"] >= 0.85
    assert ds_val["f1_score"] >= 0.85
    assert ds_val["roc_auc_score"] >= 0.90
    assert ds_val["prioritization_lift_pct"] > 10.0

    # 5. Grounded AI Incident Summary verification
    inc = r2["incident_summary"]
    metrics_backing = json.loads(inc["supporting_metrics_json"])
    assert metrics_backing["records_quarantined"] == 46
    assert metrics_backing["reconciliation_balanced"] is True
    assert inc["requires_human_approval"] is True

    # 6. Safe Test Mode (Dry-Run) must NOT mutate Silver/Gold tables
    gold_before = int(storage.query_df("SELECT COUNT(*) AS c FROM gold_media_ops_curated").iloc[0]["c"])
    dry_res = remed.run_dry_run_preview("batch_002_fault", related_incident_id=inc["incident_id"])
    gold_after_dry = int(storage.query_df("SELECT COUNT(*) AS c FROM gold_media_ops_curated").iloc[0]["c"])
    assert dry_res.mutated_production is False
    assert gold_before == gold_after_dry == (292 + 246)
    assert dry_res.eligible_records_count == 24
    assert dry_res.remaining_quarantined_count == 22

    # 7. Unapproved execution MUST be blocked by Governance Gate
    pending_ticket = remed.submit_for_approval("batch_002_fault", related_incident_id=inc["incident_id"])
    with pytest.raises(PermissionError, match="Governance Gate Blocked"):
        remed.execute_approved_remediation(pending_ticket)

    # Rejecting a ticket also blocks execution
    rejected_ticket = remed.submit_for_approval("batch_002_fault", related_incident_id=inc["incident_id"])
    remed.decide_approval(rejected_ticket, "REJECTED", "steward@diggibyte.com", "Testing rejection gate")
    with pytest.raises(PermissionError, match="Governance Gate Blocked"):
        remed.execute_approved_remediation(rejected_ticket)

    # 8. Explicit Steward Approval unlocks idempotent replay of the 24 reference/hierarchy records
    remed.decide_approval(
        pending_ticket,
        "APPROVED",
        "amit.kundu@diggibyte.com",
        "Verified crosswalks and hierarchy parent fixes in dry-run.",
    )
    exec_res = remed.execute_approved_remediation(pending_ticket)
    assert exec_res.approval_status == "EXECUTED"
    assert exec_res.eligible_records_count == 24
    assert exec_res.remaining_quarantined_count == 22

    gold_final = int(storage.query_df("SELECT COUNT(*) AS c FROM gold_media_ops_curated").iloc[0]["c"])
    assert gold_final == 292 + 246 + 24

    # Re-executing an already EXECUTED ticket is safely idempotent
    exec_again = remed.execute_approved_remediation(pending_ticket)
    assert exec_again.mutated_production is False
    assert int(storage.query_df("SELECT COUNT(*) AS c FROM gold_media_ops_curated").iloc[0]["c"]) == gold_final

    # 9. End-to-End Record Lineage Tracer across dispositions
    t_happy = trace_record_lineage(storage, "REC-B1-0001")
    assert t_happy["found"] and t_happy["final_disposition"] == "CURATED_TO_GOLD"

    t_dup = trace_record_lineage(storage, "REC-B1-DUP-0293")
    assert t_dup["found"] and t_dup["final_disposition"].startswith("DEDUPLICATED_RETRY_MERGED_TO_")

    t_remed = trace_record_lineage(storage, "REC-B2-0275")
    assert t_remed["found"] and t_remed["final_disposition"] == "QUARANTINED_THEN_REMEDIATED_TO_GOLD"

    t_defect = trace_record_lineage(storage, "REC-B2-0299")
    assert t_defect["found"] and "ISOLATED_IN_QUARANTINE" in t_defect["final_disposition"]

    storage.close()


def test_sqlite_orchestrator_script_produces_evidence_artifact(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("LAKEHOUSE_BACKEND", "sqlite")
    summary = run_complete_verification(backend_mode="sqlite", reset=True, allow_live_llm=False)
    assert summary["run1_happy"]["reconciliation"]["row_conservation_balanced"] is True
    assert summary["run2_fault"]["reconciliation"]["financial_conservation_balanced"] is True
    assert summary["governance_approved_execution"]["eligible_records_promoted"] == 24
