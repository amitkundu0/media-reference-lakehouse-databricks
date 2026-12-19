"""Multi-Task Lakeflow Workflow Entrypoint executed natively on Databricks Serverless Compute.

Orchestrates the end-to-end Media Reference & Operational Harmonization Lakehouse inside Databricks Jobs:
  - Step 1 (`bootstrap_and_happy`): Generate synthetic ERP/CRM/Partner batches, land raw files in
    `/Volumes/amit_kundu/bronze/raw_landing/`, bootstrap `amit_kundu.{bronze,silver,gold}` Delta tables,
    run Happy Path (`batch_001_happy`), and run Idempotent Retry (`IDEMPOTENT_NOOP` verification).
  - Step 2 (`fault_ds_ai`): Execute Controlled Fault Injection (`batch_002_fault`), 5-dimension DQ rules,
    4-class root-cause quarantine, 100% row/USD conservation, DS Multivariate Batch Anomaly + Exception
    Risk Scoring & Quantitative Validation, and Live Unity AI Gateway (`system.ai.claude-sonnet-5-5`) summary.
  - Step 3 (`governance_remediation`): Execute Safe Test Mode (`DRY_RUN`, 0 table mutation), submit
    Steward Governance Ticket (`PENDING_APPROVAL -> APPROVED`), run idempotent quarantine replay
    (`EXECUTED`), verify post-remediation 100% conservation, and persist run evidence JSON to UC Volume.
"""

from __future__ import annotations

import argparse
import json
import sys
import tempfile
from pathlib import Path
from typing import Any

# Ensure workspace project root is on sys.path when invoked via Databricks spark_python_task
CANDIDATE_ROOTS = [
    Path("/Workspace/Users/amit.kundu@diggibyte.com/apps/amit-media-ref-copilot"),
]
try:
    CANDIDATE_ROOTS.insert(0, Path(__file__).resolve().parent.parent)
except NameError:
    pass

for root in CANDIDATE_ROOTS:
    if (root / "src" / "config.py").exists() and str(root) not in sys.path:
        sys.path.insert(0, str(root))
        break

from src.config import PlatformConfig
from src.data_generator import generate_all_sample_batches
from src.pipeline import MediaLakehousePipeline, trace_record_lineage
from src.remediation import ControlledRemediationEngine
from src.storage import TABLE_SCHEMAS, LakehouseStorage


def _build_serverless_runtime(batches_dir: Path) -> tuple[PlatformConfig, LakehouseStorage, MediaLakehousePipeline, ControlledRemediationEngine]:
    config = PlatformConfig(
        backend_mode="databricks",
        sample_batches_dir=batches_dir,
    )
    storage = LakehouseStorage(config)
    pipeline = MediaLakehousePipeline(config, storage)
    remed = ControlledRemediationEngine(config, storage)
    return config, storage, pipeline, remed


def _fresh_temp_batches_dir() -> Path:
    return Path(tempfile.mkdtemp(prefix="media_batches_"))


def run_step_bootstrap_and_happy(reset: bool = True) -> dict[str, Any]:
    batches_dir = _fresh_temp_batches_dir()
    manifests = generate_all_sample_batches(batches_dir)
    config, storage, pipeline, _ = _build_serverless_runtime(batches_dir)

    pipeline.bootstrap(reset=reset)
    # Pre-stage both batches in /Volumes/amit_kundu/bronze/raw_landing/ so the parallel SDP Auto Loader task sees both!
    storage.upload_batch_to_volume(batches_dir / "batch_001_happy", "batch_001_happy")
    storage.upload_batch_to_volume(batches_dir / "batch_002_fault", "batch_002_fault")

    run1_happy = pipeline.run_batch("batch_001_happy", upload_to_uc_volume=False, allow_live_llm=True)
    gold_after_happy = int(
        storage.query_df(f"SELECT COUNT(*) AS c FROM {storage.table_ref('gold_media_ops_curated')}").iloc[0]["c"]
    )

    run1_retry = pipeline.run_batch("batch_001_happy", upload_to_uc_volume=False, allow_live_llm=True)
    gold_after_retry = int(
        storage.query_df(f"SELECT COUNT(*) AS c FROM {storage.table_ref('gold_media_ops_curated')}").iloc[0]["c"]
    )
    assert gold_after_happy == gold_after_retry, "Idempotency violated on batch_001_happy retry!"

    result = {
        "step": "bootstrap_and_happy",
        "generated_batches": {k: v.expected_fault_summary for k, v in manifests.items()},
        "run1_happy_id": run1_happy["ingest_run_id"],
        "run1_happy_status": run1_happy["status"],
        "run1_retry_id": run1_retry["ingest_run_id"],
        "run1_retry_status": run1_retry["status"],
        "gold_rows_verified": gold_after_retry,
    }
    print(json.dumps(result, indent=2))
    storage.close()
    return result


def run_step_fault_ds_ai() -> dict[str, Any]:
    batches_dir = _fresh_temp_batches_dir()
    generate_all_sample_batches(batches_dir)
    _, storage, pipeline, _ = _build_serverless_runtime(batches_dir)

    run2_fault = pipeline.run_batch("batch_002_fault", upload_to_uc_volume=False, allow_live_llm=True)
    result = {
        "step": "fault_ds_ai",
        "run2_fault_id": run2_fault["ingest_run_id"],
        "status": run2_fault["status"],
        "reconciliation_status": run2_fault["reconciliation"]["recon_status"],
        "batch_anomaly_score": run2_fault["batch_anomaly"]["composite_batch_risk_score"],
        "ds_f1_score": run2_fault["ds_validation"].get("f1_score"),
        "ds_prioritization_lift_pct": run2_fault["ds_validation"].get("prioritization_lift_pct"),
        "incident_id": run2_fault["incident_summary"]["incident_id"],
        "ai_model_used": run2_fault["incident_summary"]["ai_model_used"],
        "generation_mode": run2_fault["incident_summary"]["generation_mode"],
    }
    print(json.dumps(result, indent=2))
    storage.close()
    return result


def run_step_governance_remediation() -> dict[str, Any]:
    batches_dir = _fresh_temp_batches_dir()
    config, storage, _, remed = _build_serverless_runtime(batches_dir)

    inc_df = storage.query_df(
        f"SELECT * FROM {storage.table_ref('gold_incident_summaries')} "
        f"WHERE batch_id = 'batch_002_fault' ORDER BY created_at DESC LIMIT 1"
    )
    inc_id = str(inc_df.iloc[0]["incident_id"]) if not inc_df.empty else ""

    gold_before_dry = int(
        storage.query_df(f"SELECT COUNT(*) AS c FROM {storage.table_ref('gold_media_ops_curated')}").iloc[0]["c"]
    )
    dry_res = remed.run_dry_run_preview(
        batch_id="batch_002_fault",
        requested_by="amit.kundu@diggibyte.com",
        related_incident_id=inc_id,
    )
    gold_after_dry = int(
        storage.query_df(f"SELECT COUNT(*) AS c FROM {storage.table_ref('gold_media_ops_curated')}").iloc[0]["c"]
    )
    assert gold_before_dry == gold_after_dry, "Safe Dry-Run safety violated!"

    ticket_id = remed.submit_for_approval(
        batch_id="batch_002_fault",
        requested_by="amit.kundu@diggibyte.com",
        related_incident_id=inc_id,
    )
    remed.decide_approval(
        action_id=ticket_id,
        decision="APPROVED",
        approver="amit.kundu@diggibyte.com",
        approval_reason="Approved Nordic/UK crosswalk additions and EMEA_BENELUX/LATAM_SOUTH hierarchy parent repairs via Databricks Lakeflow Governance Workflow.",
    )
    exec_res = remed.execute_approved_remediation(ticket_id)

    union_sql = " UNION ALL ".join(
        f"SELECT '{config.fq_table(tname)}' AS tbl, COUNT(*) AS c FROM {storage.table_ref(tname)}"
        for tname in TABLE_SCHEMAS
    )
    cnt_df = storage.query_df(union_sql)
    table_counts = {str(r["tbl"]): int(r["c"]) for _, r in cnt_df.iterrows()}

    # Include SDP pipeline table counts if already materialized
    sdp_tables = [
        "amit_kundu.bronze.sdp_raw_partner_events_stream",
        "amit_kundu.bronze.sdp_raw_crosswalk_stream",
        "amit_kundu.silver.sdp_partner_events_validated",
        "amit_kundu.silver.sdp_partner_events_quarantine",
        "amit_kundu.gold.sdp_partner_revenue_summary_mv",
        "amit_kundu.gold.sdp_medallion_recon_summary_mv",
    ]
    sdp_counts: dict[str, int] = {}
    for stbl in sdp_tables:
        try:
            sdf = storage.query_df(f"SELECT COUNT(*) AS c FROM {stbl}")
            sdp_counts[stbl] = int(sdf.iloc[0]["c"])
        except Exception:
            pass

    runs_df = storage.query_df(
        f"SELECT * FROM {storage.table_ref('gold_pipeline_runs')} ORDER BY started_at ASC"
    )
    recon_df = storage.query_df(
        f"SELECT * FROM {storage.table_ref('gold_reconciliation_audit')} ORDER BY audited_at ASC"
    )
    ds_val_df = storage.query_df(
        f"SELECT * FROM {storage.table_ref('gold_ds_model_validation')} ORDER BY evaluated_at DESC LIMIT 1"
    )
    anom_df = storage.query_df(
        f"SELECT * FROM {storage.table_ref('gold_batch_anomaly_scores')} WHERE batch_id = 'batch_002_fault' LIMIT 1"
    )
    inc_full_df = storage.query_df(
        f"SELECT * FROM {storage.table_ref('gold_incident_summaries')} WHERE batch_id = 'batch_002_fault' ORDER BY created_at DESC LIMIT 1"
    )

    sample_remed = trace_record_lineage(storage, "REC-B2-0275")
    sample_defect = trace_record_lineage(storage, "REC-B2-0299")

    evidence = {
        "executed_in": "DATABRICKS_SERVERLESS_LAKEFLOW_JOB",
        "catalog": config.catalog,
        "medallion_schemas": config.fq_schemas,
        "volume_root": config.volume_root,
        "pipeline_runs": runs_df.to_dict(orient="records"),
        "reconciliation_audits": recon_df.to_dict(orient="records"),
        "batch_anomaly_fault": anom_df.to_dict(orient="records")[0] if not anom_df.empty else {},
        "ds_validation": ds_val_df.to_dict(orient="records")[0] if not ds_val_df.empty else {},
        "incident_summary_fault": inc_full_df.to_dict(orient="records")[0] if not inc_full_df.empty else {},
        "governance_dry_run": {
            "action_id": dry_res.action_id,
            "mutated_production": dry_res.mutated_production,
            "gold_before_dryrun": gold_before_dry,
            "gold_after_dryrun": gold_after_dry,
            "impact_preview": dry_res.impact_preview,
        },
        "governance_approved_execution": {
            "action_id": exec_res.action_id,
            "approval_status": exec_res.approval_status,
            "eligible_records_promoted": exec_res.eligible_records_count,
            "remaining_quarantined_source_defects": exec_res.remaining_quarantined_count,
            "recovered_gross_revenue_usd": exec_res.recovered_gross_revenue_usd,
            "before_state": exec_res.before_state,
            "after_state": exec_res.after_state,
        },
        "table_row_counts": table_counts,
        "sdp_pipeline_table_counts": sdp_counts,
        "sample_traces": {
            "REC-B2-0275_remediated": {
                "trace_id": sample_remed["trace_id"],
                "final_disposition": sample_remed["final_disposition"],
            },
            "REC-B2-0299_isolated_defect": {
                "trace_id": sample_defect["trace_id"],
                "final_disposition": sample_defect["final_disposition"],
            },
        },
    }

    vol_evidence_dir = Path(config.volume_root) / "job_audit"
    if vol_evidence_dir.parent.exists():
        vol_evidence_dir.mkdir(parents=True, exist_ok=True)
        (vol_evidence_dir / "latest_databricks_job_evidence.json").write_text(
            json.dumps(evidence, indent=2), encoding="utf-8"
        )

    print(json.dumps({"step": "governance_remediation", "dry_run_id": dry_res.action_id, "approved_id": exec_res.action_id, "table_row_counts": table_counts, "sdp_pipeline_table_counts": sdp_counts}, indent=2))
    storage.close()
    return evidence


def main() -> None:
    parser = argparse.ArgumentParser(description="Databricks Serverless Lakeflow Job task runner")
    parser.add_argument(
        "--step",
        required=True,
        choices=["bootstrap_and_happy", "fault_ds_ai", "governance_remediation", "idempotent_verify"],
    )
    parser.add_argument("--no-reset", action="store_true")
    args = parser.parse_args()

    if args.step == "bootstrap_and_happy":
        run_step_bootstrap_and_happy(reset=not args.no_reset)
    elif args.step == "fault_ds_ai":
        run_step_fault_ds_ai()
    elif args.step == "governance_remediation":
        run_step_governance_remediation()
    elif args.step == "idempotent_verify":
        batches_dir = _fresh_temp_batches_dir()
        generate_all_sample_batches(batches_dir)
        _, storage, pipeline, _ = _build_serverless_runtime(batches_dir)
        r_happy = pipeline.run_batch("batch_001_happy", upload_to_uc_volume=False, allow_live_llm=False)
        r_fault = pipeline.run_batch("batch_002_fault", upload_to_uc_volume=False, allow_live_llm=False)
        print(json.dumps({"happy_retry": r_happy["status"], "fault_retry": r_fault["status"]}, indent=2))
        storage.close()


if __name__ == "__main__":
    main()
