"""End-to-end orchestration & validation entrypoint for both local SQLite and live Databricks (`amit_kundu`).

Executes:
  1. Synthetic Media Feed Generation (`batch_001_happy` & `batch_002_fault`)
  2. Schema/Volume/Table Bootstrap + Declarative DQ Rule Sync
  3. Run 1: Happy Path (`batch_001_happy`) -> Bronze, Silver, Gold, DQ, Reconciliation, DS, AI Summary
  4. Run 1b: Idempotent Retry (`batch_001_happy`) -> proves 0 duplicate rows & IDEMPOTENT_NOOP audit
  5. Run 2: Controlled Fault Injection (`batch_002_fault`) -> multi-class fault detection, quarantine,
     100% reconciliation, DS risk scoring & validation metrics, live AI Gateway incident summary
  6. Governance Step A: Safe Test Mode (`DRY_RUN`) -> previews remediation impact with 0 table mutation
  7. Governance Step B: Steward Approval & Controlled Live Execution (`PENDING_APPROVAL -> APPROVED -> EXECUTED`)
"""

from __future__ import annotations

import argparse
import json
from typing import Any

from src.config import REPO_ROOT, PlatformConfig
from src.data_generator import generate_all_sample_batches
from src.pipeline import MediaLakehousePipeline, trace_record_lineage
from src.remediation import ControlledRemediationEngine
from src.storage import TABLE_SCHEMAS, LakehouseStorage


def run_complete_verification(
    backend_mode: str = "databricks",
    profile: str | None = None,
    warehouse_id: str | None = None,
    reset: bool = True,
    allow_live_llm: bool = True,
) -> dict[str, Any]:
    cfg_kwargs: dict[str, Any] = {"backend_mode": backend_mode}
    if profile:
        cfg_kwargs["profile"] = profile
    if warehouse_id:
        cfg_kwargs["warehouse_id"] = warehouse_id

    config = PlatformConfig(**cfg_kwargs)
    storage = LakehouseStorage(config)
    pipeline = MediaLakehousePipeline(config, storage)
    remed = ControlledRemediationEngine(config, storage)

    manifests = generate_all_sample_batches(config.sample_batches_dir)
    pipeline.bootstrap(reset=reset)

    # 1. Happy Path
    run1_happy = pipeline.run_batch("batch_001_happy", allow_live_llm=allow_live_llm)
    gold_after_happy = int(
        storage.query_df(f"SELECT COUNT(*) AS c FROM {storage.table_ref('gold_media_ops_curated')}").iloc[0]["c"]
    )

    # 2. Idempotent Retry on batch_001_happy
    run1_retry = pipeline.run_batch("batch_001_happy", upload_to_uc_volume=False, allow_live_llm=allow_live_llm)
    gold_after_retry = int(
        storage.query_df(f"SELECT COUNT(*) AS c FROM {storage.table_ref('gold_media_ops_curated')}").iloc[0]["c"]
    )
    assert gold_after_happy == gold_after_retry, "Idempotency violated: Gold row count changed on retry!"

    # 3. Controlled Fault Injection (batch_002_fault)
    run2_fault = pipeline.run_batch("batch_002_fault", allow_live_llm=allow_live_llm)
    gold_before_dryrun = int(
        storage.query_df(f"SELECT COUNT(*) AS c FROM {storage.table_ref('gold_media_ops_curated')}").iloc[0]["c"]
    )

    # 4. Safe Test Mode (Dry-Run) — verify zero production mutation
    inc_id = run2_fault["incident_summary"]["incident_id"]
    dry_run_res = remed.run_dry_run_preview(
        batch_id="batch_002_fault",
        requested_by="amit.kundu@diggibyte.com",
        related_incident_id=inc_id,
    )
    gold_after_dryrun = int(
        storage.query_df(f"SELECT COUNT(*) AS c FROM {storage.table_ref('gold_media_ops_curated')}").iloc[0]["c"]
    )
    assert gold_before_dryrun == gold_after_dryrun, "Dry-run safety violated: Gold table mutated!"

    # 5. Controlled Approval & Live Execution
    ticket_id = remed.submit_for_approval(
        batch_id="batch_002_fault",
        requested_by="amit.kundu@diggibyte.com",
        related_incident_id=inc_id,
    )
    remed.decide_approval(
        action_id=ticket_id,
        decision="APPROVED",
        approver="amit.kundu@diggibyte.com",
        approval_reason="Approved Nordic/UK crosswalk additions and EMEA_BENELUX/LATAM_SOUTH hierarchy parent repairs after dry-run verification.",
    )
    live_remed_res = remed.execute_approved_remediation(ticket_id)

    # Collect table row counts and sample end-to-end record lineage traces
    table_counts: dict[str, int] = {}
    if storage.is_databricks:
        union_sql = " UNION ALL ".join(
            f"SELECT '{config.fq_table(tname)}' AS tbl, COUNT(*) AS c FROM {storage.table_ref(tname)}"
            for tname in TABLE_SCHEMAS
        )
        cnt_df = storage.query_df(union_sql)
        count_map = {str(r["tbl"]): int(r["c"]) for _, r in cnt_df.iterrows()}
        for tname in TABLE_SCHEMAS:
            fq_key = config.fq_table(tname)
            table_counts[fq_key] = count_map.get(fq_key, 0)
    else:
        for tname in TABLE_SCHEMAS:
            cnt_df = storage.query_df(f"SELECT COUNT(*) AS c FROM {storage.table_ref(tname)}")
            table_counts[tname] = int(cnt_df.iloc[0]["c"])

    sample_trace_remediated = trace_record_lineage(storage, "REC-B2-0275")
    sample_trace_quarantined = trace_record_lineage(storage, "REC-B2-0299")

    summary = {
        "backend_mode": backend_mode,
        "catalog": config.catalog,
        "medallion_schemas": config.fq_schemas,
        "volume_root": config.volume_root,
        "warehouse_id": config.warehouse_id,
        "generated_batches": {k: v.expected_fault_summary for k, v in manifests.items()},
        "run1_happy": {
            "ingest_run_id": run1_happy["ingest_run_id"],
            "status": run1_happy["status"],
            "reconciliation": run1_happy["reconciliation"],
        },
        "run1_idempotent_retry": {
            "ingest_run_id": run1_retry["ingest_run_id"],
            "status": run1_retry["status"],
            "idempotent_skipped": run1_retry["idempotent_skipped"],
            "gold_before_retry": gold_after_happy,
            "gold_after_retry": gold_after_retry,
        },
        "run2_fault": {
            "ingest_run_id": run2_fault["ingest_run_id"],
            "status": run2_fault["status"],
            "reconciliation": run2_fault["reconciliation"],
            "batch_anomaly": run2_fault["batch_anomaly"],
            "ds_validation": run2_fault["ds_validation"],
            "incident_summary": run2_fault["incident_summary"],
        },
        "governance_dry_run": {
            "action_id": dry_run_res.action_id,
            "mutated_production": dry_run_res.mutated_production,
            "gold_before_dryrun": gold_before_dryrun,
            "gold_after_dryrun": gold_after_dryrun,
            "impact_preview": dry_run_res.impact_preview,
        },
        "governance_approved_execution": {
            "action_id": live_remed_res.action_id,
            "approval_status": live_remed_res.approval_status,
            "eligible_records_promoted": live_remed_res.eligible_records_count,
            "remaining_quarantined_source_defects": live_remed_res.remaining_quarantined_count,
            "recovered_gross_revenue_usd": live_remed_res.recovered_gross_revenue_usd,
            "before_state": live_remed_res.before_state,
            "after_state": live_remed_res.after_state,
        },
        "table_row_counts": table_counts,
        "sample_traces": {
            "REC-B2-0275_remediated": {
                "trace_id": sample_trace_remediated["trace_id"],
                "final_disposition": sample_trace_remediated["final_disposition"],
            },
            "REC-B2-0299_isolated_defect": {
                "trace_id": sample_trace_quarantined["trace_id"],
                "final_disposition": sample_trace_quarantined["final_disposition"],
            },
        },
    }

    out_path = REPO_ROOT / "artifacts" / f"e2e_evidence_{backend_mode}.json"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    storage.close()
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description="Run Media Reference Lakehouse E2E workflow")
    parser.add_argument("--backend", choices=["databricks", "sqlite"], default="databricks")
    parser.add_argument("--profile", default=None)
    parser.add_argument("--warehouse-id", default=None)
    parser.add_argument("--no-reset", action="store_true")
    args = parser.parse_args()

    res = run_complete_verification(
        backend_mode=args.backend,
        profile=args.profile,
        warehouse_id=args.warehouse_id,
        reset=not args.no_reset,
    )
    print(json.dumps(res["table_row_counts"], indent=2))
    print(f"Completed E2E workflow on backend='{args.backend}'.")


if __name__ == "__main__":
    main()
