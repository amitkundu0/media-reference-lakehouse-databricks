"""End-to-end Bronze -> Silver -> Gold Lakehouse Pipeline with Metadata-Driven DQ,
Idempotent Retry Protection, Financial & Row Conservation Reconciliation, DS Risk Scoring,
Grounded AI Incident Summarization, and Hop-by-Hop Record Lineage Tracing.
"""

from __future__ import annotations

import csv
import hashlib
import json
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from src.ai_explainer import generate_incident_summary
from src.config import PlatformConfig
from src.dq_engine import (
    HierarchyNodeResult,
    evaluate_partner_event,
    format_unexpected_fields,
    resolve_hierarchy,
)
from src.ds_risk_model import (
    evaluate_risk_model,
    score_batch_anomaly,
    score_quarantine_exceptions,
)
from src.storage import LakehouseStorage


def _utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _sha256(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _read_csv_dicts(path: Path) -> list[dict[str, Any]]:
    with open(path, "r", encoding="utf-8") as fh:
        return list(csv.DictReader(fh))


def _read_ndjson(path: Path) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    with open(path, "r", encoding="utf-8") as fh:
        for line in fh:
            s = line.strip()
            if s:
                rows.append(json.loads(s))
    return rows


class MediaLakehousePipeline:
    """Orchestrates repeatable Bronze -> Silver -> Gold ingestion, DQ, DS scoring, and AI summaries."""

    def __init__(self, config: PlatformConfig, storage: LakehouseStorage | None = None) -> None:
        self.config = config
        self.storage = storage or LakehouseStorage(config)
        self.dq_config = config.load_dq_config()

    def bootstrap(self, reset: bool = False) -> None:
        """Create Bronze/Silver/Gold schemas, UC volume, and all Delta tables, then sync DQ metadata."""
        self.storage.bootstrap_schema_and_tables(reset=reset)
        self.sync_dq_rules_metadata()

    def sync_dq_rules_metadata(self) -> int:
        now = _utc_now()
        self.storage.truncate_table("meta_dq_rules")
        rules = self.dq_config.get("rules", [])
        rows = [
            {
                "rule_id": r["rule_id"],
                "rule_name": r["rule_name"],
                "dimension": r["dimension"],
                "target_feed": r["target_feed"],
                "severity": r["severity"],
                "failure_category": r["failure_category"],
                "rule_expression": r["rule_expression"],
                "threshold": float(r["threshold"]),
                "active": bool(r.get("active", True)),
                "updated_at": now,
            }
            for r in rules
        ]
        return self.storage.insert_rows("meta_dq_rules", rows)

    def _log(
        self,
        log_buffer: list[dict[str, Any]],
        ingest_run_id: str,
        batch_id: str,
        stage: str,
        level: str,
        event_code: str,
        message: str,
        failure_category: str = "NONE",
        context: dict[str, Any] | None = None,
    ) -> None:
        log_buffer.append(
            {
                "log_id": f"LOG-{uuid.uuid4().hex[:12].upper()}",
                "ingest_run_id": ingest_run_id,
                "batch_id": batch_id,
                "stage": stage,
                "level": level,
                "event_code": event_code,
                "failure_category": failure_category,
                "message": message,
                "context_json": json.dumps(context or {}, sort_keys=True),
                "logged_at": _utc_now(),
            }
        )

    def run_batch(
        self,
        batch_id: str,
        batch_dir: Path | None = None,
        upload_to_uc_volume: bool = True,
        allow_live_llm: bool = True,
    ) -> dict[str, Any]:
        """Execute full idempotent Bronze -> Silver -> Gold + DQ + DS + AI workflow for one batch."""
        t0 = time.time()
        started_at = _utc_now()
        bdir = batch_dir or (self.config.sample_batches_dir / batch_id)
        ingest_run_id = f"RUN-{batch_id.upper()}-{datetime.now(timezone.utc).strftime('%H%M%S')}-{uuid.uuid4().hex[:4].upper()}"
        logs: list[dict[str, Any]] = []

        if upload_to_uc_volume:
            uploaded = self.storage.upload_batch_to_volume(bdir, batch_id)
            self._log(
                logs,
                ingest_run_id,
                batch_id,
                "VOLUME_LANDING",
                "INFO",
                "UC_VOLUME_SYNC",
                f"Synced {len(uploaded)} feed artifacts to {self.config.volume_root}/{batch_id}",
                context={"volume_files": uploaded},
            )

        # Read source feeds
        terr_raw = _read_csv_dicts(bdir / "erp_territories_hierarchy.csv")
        chan_raw = _read_csv_dicts(bdir / "erp_channel_hierarchy.csv")
        cw_raw = _read_csv_dicts(bdir / "crm_reference_crosswalk.csv")
        rat_raw = _read_csv_dicts(bdir / "regulatory_content_ratings.csv")
        events_raw = _read_ndjson(bdir / "partner_media_events.ndjson")
        gt_path = bdir / "ground_truth_labels.json"
        gt_records: dict[str, dict[str, Any]] = {}
        if gt_path.exists():
            gt_records = json.loads(gt_path.read_text(encoding="utf-8")).get("records", {})

        # Check existing record_hashes in bronze_partner_events for idempotency
        existing_df = self.storage.query_df(
            f"SELECT record_hash, event_id FROM {self.storage.table_ref('bronze_partner_events')} WHERE batch_id = '{batch_id}'"
        )
        existing_hashes = set(existing_df["record_hash"].astype(str).tolist()) if not existing_df.empty else set()

        expected_fields = set(self.dq_config["sla_policies"]["expected_partner_event_fields"])
        new_bronze_events: list[dict[str, Any]] = []
        idempotent_skipped = 0

        for ev in events_raw:
            raw_json = json.dumps(ev, sort_keys=True)
            rec_id = str(ev.get("record_id") or "")
            rhash = _sha256(f"{batch_id}|{rec_id}|{raw_json}")
            if rhash in existing_hashes:
                idempotent_skipped += 1
                continue
            unexpected = sorted(k for k in ev.keys() if k not in expected_fields)
            source_file_uri = f"{self.config.volume_root}/{batch_id}/partner_media_events.ndjson"
            new_bronze_events.append(
                {
                    "bronze_event_id": f"BRZ-EVT-{rhash[:14].upper()}",
                    "trace_id": f"TRC-{batch_id[-5:].upper()}-{rec_id}",
                    "batch_id": batch_id,
                    "ingest_run_id": ingest_run_id,
                    "source_system": str(ev.get("partner_id") or "UNKNOWN_PARTNER"),
                    "source_feed": "partner_media_events",
                    "source_file": source_file_uri,
                    "record_id": rec_id,
                    "event_id": str(ev.get("event_id") or ""),
                    "partner_id": str(ev.get("partner_id") or ""),
                    "payload_version": str(ev.get("payload_version") or "v1.0"),
                    "record_hash": rhash,
                    "raw_payload": raw_json,
                    "unexpected_fields": format_unexpected_fields(unexpected, ev),
                    "event_ts": str(ev.get("event_ts") or ""),
                    "ingest_ts": str(ev.get("ingest_ts") or ""),
                    "ingested_at": _utc_now(),
                }
            )

        # Idempotent Retry Fast-Exit Path (proves zero duplicate downstream writes!)
        if idempotent_skipped == len(events_raw) and len(new_bronze_events) == 0:
            prev_Valid_df = self.storage.query_df(
                f"SELECT COUNT(*) AS cnt, COALESCE(SUM(gross_revenue_usd), 0.0) AS rev "
                f"FROM {self.storage.table_ref('gold_media_ops_curated')} WHERE batch_id = '{batch_id}'"
            )
            valid_cnt = int(prev_Valid_df.iloc[0]["cnt"]) if not prev_Valid_df.empty else 0
            valid_rev = float(prev_Valid_df.iloc[0]["rev"]) if not prev_Valid_df.empty else 0.0

            recon_row = {
                "recon_id": f"REC-{ingest_run_id}",
                "ingest_run_id": ingest_run_id,
                "batch_id": batch_id,
                "source_feed": "partner_media_events",
                "file_records_count": len(events_raw),
                "bronze_ingested_count": 0,
                "bronze_idempotent_skipped_count": idempotent_skipped,
                "silver_valid_count": 0,
                "silver_dedup_dropped_count": 0,
                "silver_quarantined_count": 0,
                "gold_curated_count": valid_cnt,
                "row_conservation_balanced": True,
                "row_variance": 0,
                "bronze_gross_revenue_usd": 0.0,
                "silver_valid_revenue_usd": 0.0,
                "silver_dedup_revenue_usd": 0.0,
                "silver_quarantine_revenue_usd": 0.0,
                "financial_conservation_balanced": True,
                "financial_variance_usd": 0.0,
                "recon_status": "IDEMPOTENT_SKIP_VERIFIED",
                "audited_at": _utc_now(),
            }
            self.storage.insert_rows("gold_reconciliation_audit", [recon_row])

            duration = round(time.time() - t0, 2)
            run_row = {
                "ingest_run_id": ingest_run_id,
                "batch_id": batch_id,
                "run_mode": "IDEMPOTENT_RETRY",
                "status": "IDEMPOTENT_NOOP",
                "dominant_failure_category": "NONE",
                "dq_overall_pass_rate": 1.0,
                "records_in_batch": len(events_raw),
                "records_valid_gold": valid_cnt,
                "records_quarantined": 0,
                "records_dedup_or_skipped": idempotent_skipped,
                "revenue_curated_usd": round(valid_rev, 2),
                "revenue_at_risk_usd": 0.0,
                "batch_anomaly_score": 0.0,
                "batch_is_anomalous": False,
                "freshness_max_lag_hours": 0.0,
                "started_at": started_at,
                "completed_at": _utc_now(),
                "duration_sec": duration,
            }
            self.storage.insert_rows("gold_pipeline_runs", [run_row])
            self._log(
                logs,
                ingest_run_id,
                batch_id,
                "IDEMPOTENCY_GUARD",
                "INFO",
                "BATCH_ALREADY_PROCESSED",
                f"Idempotent retry verified: all {idempotent_skipped} records matched existing Bronze SHA-256 hashes; 0 duplicate Silver/Gold rows written.",
                context={"skipped_count": idempotent_skipped, "existing_gold_rows": valid_cnt},
            )
            self.storage.insert_rows("pipeline_structured_logs", logs)
            return {
                "ingest_run_id": ingest_run_id,
                "batch_id": batch_id,
                "status": "IDEMPOTENT_NOOP",
                "idempotent_skipped": idempotent_skipped,
                "gold_curated_count": valid_cnt,
                "reconciliation": recon_row,
            }

        # Persist Bronze Reference Extracts (idempotent per batch_id)
        self.storage.delete_where("bronze_reference_extracts", f"batch_id = '{batch_id}'")
        bronze_ref_rows: list[dict[str, Any]] = []
        ref_feeds = [
            ("ERP_SAP_MEDIA", "erp_territories_hierarchy", "erp_territories_hierarchy.csv", "territory_code", terr_raw),
            ("ERP_SAP_MEDIA", "erp_channel_hierarchy", "erp_channel_hierarchy.csv", "channel_code", chan_raw),
            ("CRM_RIGHTS_HUB", "crm_reference_crosswalk", "crm_reference_crosswalk.csv", "crosswalk_id", cw_raw),
            ("REG_COMPLIANCE_DB", "regulatory_content_ratings", "regulatory_content_ratings.csv", "rating_code", rat_raw),
        ]
        for sys_name, feed_name, fname, pk_col, rlist in ref_feeds:
            f_uri = f"{self.config.volume_root}/{batch_id}/{fname}"
            for r in rlist:
                raw_j = json.dumps(r, sort_keys=True)
                rid = str(r.get(pk_col) or uuid.uuid4().hex[:8])
                rhash = _sha256(f"{batch_id}|{feed_name}|{raw_j}")
                bronze_ref_rows.append(
                    {
                        "bronze_ref_id": f"BRZ-REF-{rhash[:14].upper()}",
                        "batch_id": batch_id,
                        "ingest_run_id": ingest_run_id,
                        "source_system": sys_name,
                        "source_feed": feed_name,
                        "source_file": f_uri,
                        "record_id": rid,
                        "record_hash": rhash,
                        "raw_payload": raw_j,
                        "rescued_fields": "{}",
                        "ingested_at": _utc_now(),
                    }
                )
        self.storage.insert_rows("bronze_reference_extracts", bronze_ref_rows)
        self.storage.insert_rows("bronze_partner_events", new_bronze_events)
        self._log(
            logs,
            ingest_run_id,
            batch_id,
            "BRONZE_INGEST",
            "INFO",
            "BRONZE_PERSISTED",
            f"Persisted {len(bronze_ref_rows)} reference records and {len(new_bronze_events)} partner events to Bronze.",
        )

        # Resolve Silver Reference Hierarchies & Crosswalks
        terr_resolved = resolve_hierarchy(terr_raw, "territory_code", "parent_territory_code", "territory_name")
        chan_resolved = resolve_hierarchy(chan_raw, "channel_code", "parent_channel_code", "channel_name")

        now_ts = _utc_now()
        self.storage.truncate_table("silver_dim_territory_hierarchy")
        silver_terr_rows = []
        broken_hier_nodes = []
        for r in terr_raw:
            code = r["territory_code"]
            res: HierarchyNodeResult = terr_resolved[code]
            row_obj = {
                "territory_code": code,
                "territory_name": r["territory_name"],
                "parent_territory_code": r["parent_territory_code"],
                "iso_region": r["iso_region"],
                "global_macro_region": r["global_macro_region"],
                "hierarchy_level": res.level,
                "full_hierarchy_path": res.full_path,
                "royalty_withholding_rate": float(r["royalty_withholding_rate"]),
                "is_active": str(r["is_active"]).lower() == "true",
                "hierarchy_valid": res.is_valid,
                "validation_issue": res.issue,
                "effective_from": r["effective_from"],
                "batch_id": batch_id,
                "updated_at": now_ts,
            }
            silver_terr_rows.append(row_obj)
            if not res.is_valid:
                broken_hier_nodes.append(row_obj)
        self.storage.insert_rows("silver_dim_territory_hierarchy", silver_terr_rows)

        self.storage.truncate_table("silver_dim_channel_hierarchy")
        silver_chan_rows = []
        for r in chan_raw:
            code = r["channel_code"]
            res = chan_resolved[code]
            silver_chan_rows.append(
                {
                    "channel_code": code,
                    "channel_name": r["channel_name"],
                    "parent_channel_code": r["parent_channel_code"],
                    "distribution_category": r["distribution_category"],
                    "monetization_model": r["monetization_model"],
                    "hierarchy_level": res.level,
                    "full_channel_path": res.full_path,
                    "is_active": str(r["is_active"]).lower() == "true",
                    "effective_from": r["effective_from"],
                    "batch_id": batch_id,
                    "updated_at": now_ts,
                }
            )
        self.storage.insert_rows("silver_dim_channel_hierarchy", silver_chan_rows)

        # Preserve any TEMP_APPROVED steward mappings across batches while refreshing seed mappings
        existing_temp_df = self.storage.query_df(
            f"SELECT * FROM {self.storage.table_ref('silver_code_crosswalk')} WHERE mapping_status = 'TEMP_APPROVED'"
        )
        self.storage.delete_where("silver_code_crosswalk", "mapping_status != 'TEMP_APPROVED'")
        silver_cw_rows = [
            {
                "crosswalk_id": r["crosswalk_id"],
                "domain": r["domain"],
                "source_system": r["source_system"],
                "source_code": r["source_code"],
                "canonical_code": r["canonical_code"],
                "mapping_status": r["mapping_status"],
                "effective_from": r["effective_from"],
                "approved_by": r["approved_by"],
                "batch_id": batch_id,
                "updated_at": now_ts,
            }
            for r in cw_raw
        ]
        self.storage.insert_rows("silver_code_crosswalk", silver_cw_rows)

        all_cw_rows = list(silver_cw_rows)
        if not existing_temp_df.empty:
            all_cw_rows.extend(existing_temp_df.to_dict(orient="records"))

        crosswalk_lookup: dict[tuple[str, str, str], str] = {}
        partner_map_counts: dict[str, int] = {}
        for r in all_cw_rows:
            if r["mapping_status"] in ("ACTIVE", "TEMP_APPROVED"):
                crosswalk_lookup[(r["domain"], r["source_system"], r["source_code"])] = r["canonical_code"]
                partner_map_counts[r["canonical_code"]] = partner_map_counts.get(r["canonical_code"], 0) + 1

        rating_map = {
            r["rating_code"]: {
                "min_viewer_age": int(r["min_viewer_age"]),
                "regulatory_board": r["regulatory_board"],
                "compliance_mandatory": str(r["compliance_mandatory"]).lower() == "true",
                "rating_name": r["rating_name"],
            }
            for r in rat_raw
        }

        # Curate Gold Master Reference & Flattened Hierarchy table
        self.storage.truncate_table("gold_dim_reference_hierarchy")
        gold_ref_rows: list[dict[str, Any]] = []
        for r in silver_terr_rows:
            code = r["territory_code"]
            h = terr_resolved[code]
            gold_ref_rows.append(
                {
                    "reference_key": f"TERR:{code}",
                    "domain": "TERRITORY",
                    "canonical_code": code,
                    "canonical_name": r["territory_name"],
                    "parent_code": r["parent_territory_code"],
                    "level_1_global": h.level_1,
                    "level_2_region": h.level_2,
                    "level_3_market": h.level_3,
                    "full_path": h.full_path,
                    "mapped_partner_codes_count": partner_map_counts.get(code, 0),
                    "downstream_dependent_nodes": h.downstream_dependents,
                    "regulatory_compliance_required": True,
                    "royalty_rate": float(r["royalty_withholding_rate"]),
                    "hierarchy_health_status": "HEALTHY" if h.is_valid else h.issue,
                    "batch_id": batch_id,
                    "curated_at": now_ts,
                }
            )
        for r in silver_chan_rows:
            code = r["channel_code"]
            h = chan_resolved[code]
            gold_ref_rows.append(
                {
                    "reference_key": f"CHAN:{code}",
                    "domain": "CHANNEL",
                    "canonical_code": code,
                    "canonical_name": r["channel_name"],
                    "parent_code": r["parent_channel_code"],
                    "level_1_global": h.level_1,
                    "level_2_region": h.level_2,
                    "level_3_market": h.level_3,
                    "full_path": h.full_path,
                    "mapped_partner_codes_count": partner_map_counts.get(code, 0),
                    "downstream_dependent_nodes": h.downstream_dependents,
                    "regulatory_compliance_required": False,
                    "royalty_rate": 0.0,
                    "hierarchy_health_status": "HEALTHY" if h.is_valid else h.issue,
                    "batch_id": batch_id,
                    "curated_at": now_ts,
                }
            )
        for rcode, rmeta in rating_map.items():
            gold_ref_rows.append(
                {
                    "reference_key": f"RAT:{rcode}",
                    "domain": "RATING",
                    "canonical_code": rcode,
                    "canonical_name": rmeta["rating_name"],
                    "parent_code": "GLOBAL_RATINGS",
                    "level_1_global": "GLOBAL_RATINGS",
                    "level_2_region": rmeta["regulatory_board"],
                    "level_3_market": rcode,
                    "full_path": f"GLOBAL_RATINGS > {rmeta['regulatory_board']} > {rcode}",
                    "mapped_partner_codes_count": partner_map_counts.get(rcode, 0),
                    "downstream_dependent_nodes": 0,
                    "regulatory_compliance_required": rmeta["compliance_mandatory"],
                    "royalty_rate": 0.0,
                    "hierarchy_health_status": "HEALTHY",
                    "batch_id": batch_id,
                    "curated_at": now_ts,
                }
            )
        self.storage.insert_rows("gold_dim_reference_hierarchy", gold_ref_rows)

        # Evaluate Partner Events -> Silver Valid vs Dedup vs Silver Quarantine Exceptions
        seen_events_df = self.storage.query_df(
            f"SELECT event_id FROM {self.storage.table_ref('silver_media_events_valid')} WHERE batch_id != '{batch_id}'"
        )
        seen_event_ids = set(seen_events_df["event_id"].astype(str).tolist()) if not seen_events_df.empty else set()

        valid_silver_rows: list[dict[str, Any]] = []
        quarantine_rows: list[dict[str, Any]] = []
        gold_ops_rows: list[dict[str, Any]] = []

        rule_fail_records: dict[str, list[str]] = {r["rule_id"]: [] for r in self.dq_config["rules"]}
        bronze_rev_total = 0.0
        valid_rev_total = 0.0
        dedup_rev_total = 0.0
        quarantine_rev_total = 0.0
        dedup_count = 0
        schema_drift_count = 0
        unmapped_ref_count = 0
        lag_hours_all: list[float] = []

        breach_hours = float(self.dq_config["sla_policies"]["partner_events_freshness_breach_hours"])
        terr_by_code = {r["territory_code"]: r for r in silver_terr_rows}
        chan_by_code = {r["channel_code"]: r for r in silver_chan_rows}

        for brz in new_bronze_events:
            payload = json.loads(brz["raw_payload"])
            try:
                raw_gross = float(payload.get("gross_revenue_usd") or 0.0)
            except (TypeError, ValueError):
                raw_gross = 0.0
            try:
                raw_royalty = float(payload.get("royalty_settlement_usd") or 0.0)
            except (TypeError, ValueError):
                raw_royalty = 0.0

            bronze_rev_total += raw_gross

            ev_eval = evaluate_partner_event(
                payload=payload,
                seen_event_ids=seen_event_ids,
                dq_config=self.dq_config,
                crosswalk_lookup=crosswalk_lookup,
                territory_hierarchy=terr_resolved,
                channel_hierarchy=chan_resolved,
                valid_ratings=set(rating_map.keys()),
            )

            if ev_eval.has_schema_drift:
                schema_drift_count += 1
                rule_fail_records["DQ-SCH-001"].append(brz["record_id"])

            if ev_eval.is_duplicate:
                dedup_count += 1
                dedup_rev_total += raw_gross
                rule_fail_records["DQ-UNQ-001"].append(brz["record_id"])
                continue

            lag_hours_all.append(ev_eval.freshness_lag_hours)
            if ev_eval.freshness_lag_hours > breach_hours:
                rule_fail_records["DQ-FRS-001"].append(brz["record_id"])

            if ev_eval.is_valid:
                valid_rev_total += raw_gross
                s_row = {
                    "trace_id": brz["trace_id"],
                    "record_id": brz["record_id"],
                    "event_id": brz["event_id"],
                    "batch_id": batch_id,
                    "ingest_run_id": ingest_run_id,
                    "partner_id": brz["partner_id"],
                    "asset_id": str(payload["asset_id"]),
                    "content_title": str(payload.get("content_title") or ""),
                    "genre_code": str(payload.get("genre_code") or ""),
                    "partner_territory_code": str(payload["partner_territory_code"]),
                    "canonical_territory_code": ev_eval.canonical_territory,
                    "partner_channel_code": str(payload["partner_channel_code"]),
                    "canonical_channel_code": ev_eval.canonical_channel,
                    "partner_rating_code": str(payload["partner_rating_code"]),
                    "canonical_rating_code": ev_eval.canonical_rating,
                    "currency_code": str(payload["currency_code"]),
                    "impressions": int(payload["impressions"]),
                    "gross_revenue_usd": round(raw_gross, 2),
                    "royalty_settlement_usd": round(raw_royalty, 2),
                    "event_ts": brz["event_ts"],
                    "ingest_ts": brz["ingest_ts"],
                    "freshness_lag_hours": ev_eval.freshness_lag_hours,
                    "is_late_arrival": ev_eval.is_late_arrival,
                    "payload_version": brz["payload_version"],
                    "has_schema_drift": ev_eval.has_schema_drift,
                    "unexpected_fields": brz["unexpected_fields"],
                    "source_file": brz["source_file"],
                    "processed_at": now_ts,
                }
                valid_silver_rows.append(s_row)

                t_meta = terr_by_code[ev_eval.canonical_territory]
                c_meta = chan_by_code[ev_eval.canonical_channel]
                r_meta = rating_map[ev_eval.canonical_rating]
                wh_tax = round(raw_royalty * float(t_meta["royalty_withholding_rate"]), 2)
                net_payable = round(raw_royalty - wh_tax, 2)
                if ev_eval.freshness_lag_hours > breach_hours:
                    sla_status = "SLA_BREACH"
                elif ev_eval.is_late_arrival:
                    sla_status = "LATE_WITHIN_GRACE"
                else:
                    sla_status = "ON_TIME"

                gold_ops_rows.append(
                    {
                        "curated_id": f"GLD-{brz['record_id']}",
                        "trace_id": brz["trace_id"],
                        "record_id": brz["record_id"],
                        "event_id": brz["event_id"],
                        "batch_id": batch_id,
                        "event_date": brz["event_ts"][:10],
                        "partner_id": brz["partner_id"],
                        "asset_id": s_row["asset_id"],
                        "content_title": s_row["content_title"],
                        "genre_code": s_row["genre_code"],
                        "canonical_territory_code": ev_eval.canonical_territory,
                        "territory_name": t_meta["territory_name"],
                        "iso_region": t_meta["iso_region"],
                        "global_macro_region": t_meta["global_macro_region"],
                        "full_territory_path": t_meta["full_hierarchy_path"],
                        "canonical_channel_code": ev_eval.canonical_channel,
                        "channel_name": c_meta["channel_name"],
                        "distribution_category": c_meta["distribution_category"],
                        "canonical_rating_code": ev_eval.canonical_rating,
                        "min_viewer_age": r_meta["min_viewer_age"],
                        "regulatory_board": r_meta["regulatory_board"],
                        "impressions": s_row["impressions"],
                        "gross_revenue_usd": s_row["gross_revenue_usd"],
                        "royalty_settlement_usd": s_row["royalty_settlement_usd"],
                        "withholding_tax_usd": wh_tax,
                        "net_licensor_payable_usd": net_payable,
                        "sla_status": sla_status,
                        "remediation_applied": False,
                        "curated_at": now_ts,
                    }
                )
            else:
                quarantine_rev_total += raw_gross
                if ev_eval.failure_category == "DOWNSTREAM_DEPENDENCY":
                    unmapped_ref_count += 1
                for rid_rule in ev_eval.failed_rule_ids:
                    if rid_rule in rule_fail_records and brz["record_id"] not in rule_fail_records[rid_rule]:
                        rule_fail_records[rid_rule].append(brz["record_id"])

                quarantine_rows.append(
                    {
                        "exception_id": f"EXC-{brz['record_id']}",
                        "trace_id": brz["trace_id"],
                        "record_id": brz["record_id"],
                        "event_id": brz["event_id"],
                        "batch_id": batch_id,
                        "ingest_run_id": ingest_run_id,
                        "source_feed": "partner_media_events",
                        "partner_id": brz["partner_id"],
                        "failed_rule_ids": ",".join(ev_eval.failed_rule_ids),
                        "primary_dimension": ev_eval.primary_dimension,
                        "failure_category": ev_eval.failure_category,
                        "severity": ev_eval.severity,
                        "unmapped_code": ev_eval.unmapped_code,
                        "unmapped_domain": ev_eval.unmapped_domain,
                        "gross_revenue_usd": round(raw_gross, 2),
                        "royalty_exposure_usd": round(raw_royalty, 2),
                        "raw_payload": brz["raw_payload"],
                        "diagnostic_detail": ev_eval.diagnostic_detail,
                        "remediation_status": "OPEN",
                        "source_file": brz["source_file"],
                        "quarantined_at": now_ts,
                        "remediated_at": None,
                    }
                )

        self.storage.insert_rows("silver_media_events_valid", valid_silver_rows)
        self.storage.insert_rows("silver_quarantine_exceptions", quarantine_rows)
        self.storage.insert_rows("gold_media_ops_curated", gold_ops_rows)

        # Row & Financial Conservation Reconciliation Proof
        bronze_cnt = len(new_bronze_events)
        valid_cnt = len(valid_silver_rows)
        quar_cnt = len(quarantine_rows)
        row_var = bronze_cnt - (valid_cnt + dedup_count + quar_cnt)
        row_balanced = row_var == 0

        fin_var = round(bronze_rev_total - (valid_rev_total + dedup_rev_total + quarantine_rev_total), 2)
        fin_balanced = abs(fin_var) < 0.01

        recon_row = {
            "recon_id": f"REC-{ingest_run_id}",
            "ingest_run_id": ingest_run_id,
            "batch_id": batch_id,
            "source_feed": "partner_media_events",
            "file_records_count": len(events_raw),
            "bronze_ingested_count": bronze_cnt,
            "bronze_idempotent_skipped_count": idempotent_skipped,
            "silver_valid_count": valid_cnt,
            "silver_dedup_dropped_count": dedup_count,
            "silver_quarantined_count": quar_cnt,
            "gold_curated_count": len(gold_ops_rows),
            "row_conservation_balanced": row_balanced,
            "row_variance": row_var,
            "bronze_gross_revenue_usd": round(bronze_rev_total, 2),
            "silver_valid_revenue_usd": round(valid_rev_total, 2),
            "silver_dedup_revenue_usd": round(dedup_rev_total, 2),
            "silver_quarantine_revenue_usd": round(quarantine_rev_total, 2),
            "financial_conservation_balanced": fin_balanced,
            "financial_variance_usd": fin_var,
            "recon_status": "BALANCED_100_PCT" if (row_balanced and fin_balanced) else "RECON_VARIANCE_ALERT",
            "audited_at": now_ts,
        }
        self.storage.insert_rows("gold_reconciliation_audit", [recon_row])

        # Persist 5-Dimension DQ Rule Check Results
        dq_result_rows: list[dict[str, Any]] = []
        for rule in self.dq_config["rules"]:
            rid = rule["rule_id"]
            thr = float(rule["threshold"])
            if rid == "DQ-REC-003":
                eval_n = len(silver_terr_rows)
                fail_ids = [n["territory_code"] for n in broken_hier_nodes]
                fail_n = len(fail_ids)
            elif rid == "DQ-REC-004":
                eval_n = bronze_cnt
                fail_ids = [] if (row_balanced and fin_balanced) else ["RECON_MISMATCH"]
                fail_n = 0 if (row_balanced and fin_balanced) else 1
            else:
                eval_n = max(1, bronze_cnt)
                fail_ids = rule_fail_records.get(rid, [])
                fail_n = len(fail_ids)

            pass_n = max(0, eval_n - fail_n)
            prate = round(pass_n / max(1, eval_n), 4)
            if prate >= thr:
                st = "PASS"
            elif rule["severity"] == "WARNING":
                st = "WARN"
            else:
                st = "FAIL"

            dq_result_rows.append(
                {
                    "check_result_id": f"CHK-{ingest_run_id}-{rid}",
                    "ingest_run_id": ingest_run_id,
                    "batch_id": batch_id,
                    "rule_id": rid,
                    "rule_name": rule["rule_name"],
                    "dimension": rule["dimension"],
                    "target_feed": rule["target_feed"],
                    "failure_category": rule["failure_category"],
                    "severity": rule["severity"],
                    "records_evaluated": eval_n,
                    "records_passed": pass_n,
                    "records_failed": fail_n,
                    "pass_rate": prate,
                    "threshold": thr,
                    "status": st,
                    "sample_failed_ids": ",".join(fail_ids[:8]),
                    "details": f"Evaluated {eval_n} items: {pass_n} passed, {fail_n} failed (pass_rate={prate:.2%}, threshold={thr:.2%})",
                    "checked_at": now_ts,
                }
            )
        self.storage.insert_rows("gold_dq_check_results", dq_result_rows)

        # Data Science Batch Anomaly & Exception Operational Risk Scoring
        batch_anom = score_batch_anomaly(
            batch_id=batch_id,
            ingest_run_id=ingest_run_id,
            total_records=bronze_cnt,
            quarantined_records=quar_cnt,
            duplicate_records=dedup_count,
            schema_drift_records=schema_drift_count,
            unmapped_ref_records=unmapped_ref_count,
            lag_hours_list=lag_hours_all,
            total_revenue_usd=bronze_rev_total,
            quarantine_revenue_usd=quarantine_rev_total,
        )
        self.storage.delete_where("gold_batch_anomaly_scores", f"batch_id = '{batch_id}'")
        self.storage.insert_rows("gold_batch_anomaly_scores", [batch_anom])

        blast_lookup = {code: node.downstream_dependents + 2 for code, node in terr_resolved.items()}
        # Include event count per unmapped code so widely used broken codes reflect true operational blast radius
        code_event_freq: dict[str, int] = {}
        for q in quarantine_rows:
            uc = q.get("unmapped_code") or ""
            if uc:
                code_event_freq[uc] = code_event_freq.get(uc, 0) + 1
        for uc, freq in code_event_freq.items():
            blast_lookup[uc] = blast_lookup.get(uc, 0) + min(6, freq // 2)

        scored_exceptions = score_quarantine_exceptions(
            exceptions=quarantine_rows,
            batch_defect_zscore=float(batch_anom["robust_z_max"]),
            hierarchy_blast_lookup=blast_lookup,
            ground_truth_map=gt_records,
        )
        if scored_exceptions:
            self.storage.delete_where("gold_exception_risk_scores", f"batch_id = '{batch_id}'")
            self.storage.insert_rows("gold_exception_risk_scores", scored_exceptions)
            eval_metrics = evaluate_risk_model(scored_exceptions)
            if eval_metrics:
                self.storage.insert_rows("gold_ds_model_validation", [eval_metrics])
        else:
            eval_metrics = {}

        # Determine dominant failure category & overall pass rate
        dq_overall_pass = round(sum(r["pass_rate"] for r in dq_result_rows) / max(1, len(dq_result_rows)), 4)
        if quar_cnt == 0:
            dom_cat = "NONE"
            run_status = "SUCCESS"
            run_mode = "INITIAL_INGEST"
        else:
            cat_freq: dict[str, int] = {}
            for q in quarantine_rows:
                c = q["failure_category"]
                cat_freq[c] = cat_freq.get(c, 0) + 1
            dom_cat = max(cat_freq.items(), key=lambda kv: kv[1])[0]
            run_status = "COMPLETED_WITH_QUARANTINE"
            run_mode = "FAULT_INJECTION" if "fault" in batch_id else "INITIAL_INGEST"

        duration = round(time.time() - t0, 2)
        run_row = {
            "ingest_run_id": ingest_run_id,
            "batch_id": batch_id,
            "run_mode": run_mode,
            "status": run_status,
            "dominant_failure_category": dom_cat,
            "dq_overall_pass_rate": dq_overall_pass,
            "records_in_batch": bronze_cnt,
            "records_valid_gold": len(gold_ops_rows),
            "records_quarantined": quar_cnt,
            "records_dedup_or_skipped": dedup_count,
            "revenue_curated_usd": round(valid_rev_total, 2),
            "revenue_at_risk_usd": round(abs(quarantine_rev_total), 2),
            "batch_anomaly_score": batch_anom["composite_batch_risk_score"],
            "batch_is_anomalous": batch_anom["is_anomalous"],
            "freshness_max_lag_hours": round(max(lag_hours_all) if lag_hours_all else 0.0, 2),
            "started_at": started_at,
            "completed_at": _utc_now(),
            "duration_sec": duration,
        }
        self.storage.insert_rows("gold_pipeline_runs", [run_row])

        # Generate Grounded AI Incident Summary
        incident = generate_incident_summary(
            config=self.config,
            run_summary=run_row,
            dq_results=dq_result_rows,
            reconciliation=recon_row,
            batch_anomaly=batch_anom,
            top_exceptions=scored_exceptions,
            broken_hierarchy_nodes=broken_hier_nodes,
            allow_live_llm=allow_live_llm,
        )
        self.storage.insert_rows("gold_incident_summaries", [incident])

        self._log(
            logs,
            ingest_run_id,
            batch_id,
            "PIPELINE_COMPLETE",
            "WARNING" if quar_cnt > 0 else "INFO",
            "RUN_SUMMARY",
            (
                f"Batch {batch_id} finished ({run_status}): Gold={len(gold_ops_rows)}, "
                f"Dedup={dedup_count}, Quarantined={quar_cnt}, Recon={recon_row['recon_status']}"
            ),
            failure_category=dom_cat,
            context={
                "incident_id": incident["incident_id"],
                "ai_model_used": incident["ai_model_used"],
                "batch_anomaly_score": batch_anom["composite_batch_risk_score"],
            },
        )
        self.storage.insert_rows("pipeline_structured_logs", logs)

        return {
            "ingest_run_id": ingest_run_id,
            "batch_id": batch_id,
            "status": run_status,
            "run_summary": run_row,
            "reconciliation": recon_row,
            "dq_results": dq_result_rows,
            "batch_anomaly": batch_anom,
            "scored_exceptions_count": len(scored_exceptions),
            "ds_validation": eval_metrics,
            "incident_summary": incident,
        }


def trace_record_lineage(storage: LakehouseStorage, identifier: str) -> dict[str, Any]:
    """Trace any record_id, event_id, or trace_id end-to-end across Bronze -> Silver/Quarantine -> Gold -> Audit."""
    safe_id = identifier.strip().replace("'", "''")
    brz_df = storage.query_df(
        f"SELECT * FROM {storage.table_ref('bronze_partner_events')} "
        f"WHERE record_id = '{safe_id}' OR event_id = '{safe_id}' OR trace_id = '{safe_id}' "
        f"ORDER BY ingested_at ASC"
    )
    if brz_df.empty:
        return {"found": False, "identifier": identifier, "stages": []}

    primary = brz_df.iloc[0].to_dict()
    rec_id = primary["record_id"]
    evt_id = primary["event_id"]
    batch_id = primary["batch_id"]

    sil_df = storage.query_df(
        f"SELECT * FROM {storage.table_ref('silver_media_events_valid')} "
        f"WHERE record_id = '{rec_id}' OR event_id = '{evt_id}'"
    )
    quar_df = storage.query_df(
        f"SELECT * FROM {storage.table_ref('silver_quarantine_exceptions')} "
        f"WHERE record_id = '{rec_id}'"
    )
    risk_df = storage.query_df(
        f"SELECT * FROM {storage.table_ref('gold_exception_risk_scores')} "
        f"WHERE record_id = '{rec_id}'"
    )
    gold_df = storage.query_df(
        f"SELECT * FROM {storage.table_ref('gold_media_ops_curated')} "
        f"WHERE record_id = '{rec_id}' OR event_id = '{evt_id}'"
    )
    gov_df = storage.query_df(
        f"SELECT * FROM {storage.table_ref('governance_approval_audit')} "
        f"WHERE batch_id = '{batch_id}' ORDER BY created_at DESC"
    )
    recon_df = storage.query_df(
        f"SELECT * FROM {storage.table_ref('gold_reconciliation_audit')} "
        f"WHERE batch_id = '{batch_id}' ORDER BY audited_at DESC"
    )

    if not quar_df.empty:
        q_row = quar_df.iloc[0].to_dict()
        if q_row.get("remediation_status") == "REMEDIATED":
            disposition = "QUARANTINED_THEN_REMEDIATED_TO_GOLD"
        else:
            disposition = f"ISOLATED_IN_QUARANTINE ({q_row.get('failure_category')})"
    elif not sil_df.empty and sil_df.iloc[0]["record_id"] == rec_id:
        disposition = "CURATED_TO_GOLD"
    elif not sil_df.empty:
        disposition = f"DEDUPLICATED_RETRY_MERGED_TO_{sil_df.iloc[0]['record_id']}"
    else:
        disposition = "BRONZE_CAPTURED"

    return {
        "found": True,
        "identifier": identifier,
        "record_id": rec_id,
        "event_id": evt_id,
        "trace_id": primary["trace_id"],
        "batch_id": batch_id,
        "final_disposition": disposition,
        "source_landing": {
            "source_system": primary["source_system"],
            "source_feed": primary["source_feed"],
            "source_file": primary["source_file"],
            "payload_version": primary["payload_version"],
        },
        "bronze_records": brz_df.to_dict(orient="records"),
        "silver_valid_records": sil_df.to_dict(orient="records"),
        "silver_quarantine_records": quar_df.to_dict(orient="records"),
        "ds_risk_assessment": risk_df.to_dict(orient="records"),
        "gold_curated_records": gold_df.to_dict(orient="records"),
        "reconciliation_proof": recon_df.to_dict(orient="records"),
        "governance_audit_trail": gov_df.to_dict(orient="records"),
    }
