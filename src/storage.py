"""Dual-mode Lakehouse storage adapter:
  - 'databricks': executes DDL/DML against Unity Catalog Medallion schemas
    (`amit_kundu.bronze.*`, `amit_kundu.silver.*`, `amit_kundu.gold.*`) via databricks-sql-connector
    and uploads raw landing files to Unity Catalog Volume (`/Volumes/amit_kundu/bronze/raw_landing`)
    via Databricks SDK WorkspaceClient.
  - 'sqlite': executes identical relational schemas against a local SQLite database for sub-second
    offline pytest verification and local dry-run testing.
"""

from __future__ import annotations

import io
import math
import os
import sqlite3
from datetime import date, datetime
from pathlib import Path
from typing import Any

import pandas as pd

from src.config import PlatformConfig, ensure_local_databricks_env

# Schema definitions: (column_name, spark_sql_type, sqlite_type)
TABLE_SCHEMAS: dict[str, list[tuple[str, str, str]]] = {
    "meta_dq_rules": [
        ("rule_id", "STRING", "TEXT"),
        ("rule_name", "STRING", "TEXT"),
        ("dimension", "STRING", "TEXT"),
        ("target_feed", "STRING", "TEXT"),
        ("severity", "STRING", "TEXT"),
        ("failure_category", "STRING", "TEXT"),
        ("rule_expression", "STRING", "TEXT"),
        ("threshold", "DOUBLE", "REAL"),
        ("active", "BOOLEAN", "INTEGER"),
        ("updated_at", "STRING", "TEXT"),
    ],
    "bronze_reference_extracts": [
        ("bronze_ref_id", "STRING", "TEXT"),
        ("batch_id", "STRING", "TEXT"),
        ("ingest_run_id", "STRING", "TEXT"),
        ("source_system", "STRING", "TEXT"),
        ("source_feed", "STRING", "TEXT"),
        ("source_file", "STRING", "TEXT"),
        ("record_id", "STRING", "TEXT"),
        ("record_hash", "STRING", "TEXT"),
        ("raw_payload", "STRING", "TEXT"),
        ("rescued_fields", "STRING", "TEXT"),
        ("ingested_at", "STRING", "TEXT"),
    ],
    "bronze_partner_events": [
        ("bronze_event_id", "STRING", "TEXT"),
        ("trace_id", "STRING", "TEXT"),
        ("batch_id", "STRING", "TEXT"),
        ("ingest_run_id", "STRING", "TEXT"),
        ("source_system", "STRING", "TEXT"),
        ("source_feed", "STRING", "TEXT"),
        ("source_file", "STRING", "TEXT"),
        ("record_id", "STRING", "TEXT"),
        ("event_id", "STRING", "TEXT"),
        ("partner_id", "STRING", "TEXT"),
        ("payload_version", "STRING", "TEXT"),
        ("record_hash", "STRING", "TEXT"),
        ("raw_payload", "STRING", "TEXT"),
        ("unexpected_fields", "STRING", "TEXT"),
        ("event_ts", "STRING", "TEXT"),
        ("ingest_ts", "STRING", "TEXT"),
        ("ingested_at", "STRING", "TEXT"),
    ],
    "silver_dim_territory_hierarchy": [
        ("territory_code", "STRING", "TEXT"),
        ("territory_name", "STRING", "TEXT"),
        ("parent_territory_code", "STRING", "TEXT"),
        ("iso_region", "STRING", "TEXT"),
        ("global_macro_region", "STRING", "TEXT"),
        ("hierarchy_level", "INT", "INTEGER"),
        ("full_hierarchy_path", "STRING", "TEXT"),
        ("royalty_withholding_rate", "DOUBLE", "REAL"),
        ("is_active", "BOOLEAN", "INTEGER"),
        ("hierarchy_valid", "BOOLEAN", "INTEGER"),
        ("validation_issue", "STRING", "TEXT"),
        ("effective_from", "STRING", "TEXT"),
        ("batch_id", "STRING", "TEXT"),
        ("updated_at", "STRING", "TEXT"),
    ],
    "silver_dim_channel_hierarchy": [
        ("channel_code", "STRING", "TEXT"),
        ("channel_name", "STRING", "TEXT"),
        ("parent_channel_code", "STRING", "TEXT"),
        ("distribution_category", "STRING", "TEXT"),
        ("monetization_model", "STRING", "TEXT"),
        ("hierarchy_level", "INT", "INTEGER"),
        ("full_channel_path", "STRING", "TEXT"),
        ("is_active", "BOOLEAN", "INTEGER"),
        ("effective_from", "STRING", "TEXT"),
        ("batch_id", "STRING", "TEXT"),
        ("updated_at", "STRING", "TEXT"),
    ],
    "silver_code_crosswalk": [
        ("crosswalk_id", "STRING", "TEXT"),
        ("domain", "STRING", "TEXT"),
        ("source_system", "STRING", "TEXT"),
        ("source_code", "STRING", "TEXT"),
        ("canonical_code", "STRING", "TEXT"),
        ("mapping_status", "STRING", "TEXT"),
        ("effective_from", "STRING", "TEXT"),
        ("approved_by", "STRING", "TEXT"),
        ("batch_id", "STRING", "TEXT"),
        ("updated_at", "STRING", "TEXT"),
    ],
    "silver_media_events_valid": [
        ("trace_id", "STRING", "TEXT"),
        ("record_id", "STRING", "TEXT"),
        ("event_id", "STRING", "TEXT"),
        ("batch_id", "STRING", "TEXT"),
        ("ingest_run_id", "STRING", "TEXT"),
        ("partner_id", "STRING", "TEXT"),
        ("asset_id", "STRING", "TEXT"),
        ("content_title", "STRING", "TEXT"),
        ("genre_code", "STRING", "TEXT"),
        ("partner_territory_code", "STRING", "TEXT"),
        ("canonical_territory_code", "STRING", "TEXT"),
        ("partner_channel_code", "STRING", "TEXT"),
        ("canonical_channel_code", "STRING", "TEXT"),
        ("partner_rating_code", "STRING", "TEXT"),
        ("canonical_rating_code", "STRING", "TEXT"),
        ("currency_code", "STRING", "TEXT"),
        ("impressions", "BIGINT", "INTEGER"),
        ("gross_revenue_usd", "DOUBLE", "REAL"),
        ("royalty_settlement_usd", "DOUBLE", "REAL"),
        ("event_ts", "STRING", "TEXT"),
        ("ingest_ts", "STRING", "TEXT"),
        ("freshness_lag_hours", "DOUBLE", "REAL"),
        ("is_late_arrival", "BOOLEAN", "INTEGER"),
        ("payload_version", "STRING", "TEXT"),
        ("has_schema_drift", "BOOLEAN", "INTEGER"),
        ("unexpected_fields", "STRING", "TEXT"),
        ("source_file", "STRING", "TEXT"),
        ("processed_at", "STRING", "TEXT"),
    ],
    "silver_quarantine_exceptions": [
        ("exception_id", "STRING", "TEXT"),
        ("trace_id", "STRING", "TEXT"),
        ("record_id", "STRING", "TEXT"),
        ("event_id", "STRING", "TEXT"),
        ("batch_id", "STRING", "TEXT"),
        ("ingest_run_id", "STRING", "TEXT"),
        ("source_feed", "STRING", "TEXT"),
        ("partner_id", "STRING", "TEXT"),
        ("failed_rule_ids", "STRING", "TEXT"),
        ("primary_dimension", "STRING", "TEXT"),
        ("failure_category", "STRING", "TEXT"),
        ("severity", "STRING", "TEXT"),
        ("unmapped_code", "STRING", "TEXT"),
        ("unmapped_domain", "STRING", "TEXT"),
        ("gross_revenue_usd", "DOUBLE", "REAL"),
        ("royalty_exposure_usd", "DOUBLE", "REAL"),
        ("raw_payload", "STRING", "TEXT"),
        ("diagnostic_detail", "STRING", "TEXT"),
        ("remediation_status", "STRING", "TEXT"),
        ("source_file", "STRING", "TEXT"),
        ("quarantined_at", "STRING", "TEXT"),
        ("remediated_at", "STRING", "TEXT"),
    ],
    "gold_dim_reference_hierarchy": [
        ("reference_key", "STRING", "TEXT"),
        ("domain", "STRING", "TEXT"),
        ("canonical_code", "STRING", "TEXT"),
        ("canonical_name", "STRING", "TEXT"),
        ("parent_code", "STRING", "TEXT"),
        ("level_1_global", "STRING", "TEXT"),
        ("level_2_region", "STRING", "TEXT"),
        ("level_3_market", "STRING", "TEXT"),
        ("full_path", "STRING", "TEXT"),
        ("mapped_partner_codes_count", "INT", "INTEGER"),
        ("downstream_dependent_nodes", "INT", "INTEGER"),
        ("regulatory_compliance_required", "BOOLEAN", "INTEGER"),
        ("royalty_rate", "DOUBLE", "REAL"),
        ("hierarchy_health_status", "STRING", "TEXT"),
        ("batch_id", "STRING", "TEXT"),
        ("curated_at", "STRING", "TEXT"),
    ],
    "gold_media_ops_curated": [
        ("curated_id", "STRING", "TEXT"),
        ("trace_id", "STRING", "TEXT"),
        ("record_id", "STRING", "TEXT"),
        ("event_id", "STRING", "TEXT"),
        ("batch_id", "STRING", "TEXT"),
        ("event_date", "STRING", "TEXT"),
        ("partner_id", "STRING", "TEXT"),
        ("asset_id", "STRING", "TEXT"),
        ("content_title", "STRING", "TEXT"),
        ("genre_code", "STRING", "TEXT"),
        ("canonical_territory_code", "STRING", "TEXT"),
        ("territory_name", "STRING", "TEXT"),
        ("iso_region", "STRING", "TEXT"),
        ("global_macro_region", "STRING", "TEXT"),
        ("full_territory_path", "STRING", "TEXT"),
        ("canonical_channel_code", "STRING", "TEXT"),
        ("channel_name", "STRING", "TEXT"),
        ("distribution_category", "STRING", "TEXT"),
        ("canonical_rating_code", "STRING", "TEXT"),
        ("min_viewer_age", "INT", "INTEGER"),
        ("regulatory_board", "STRING", "TEXT"),
        ("impressions", "BIGINT", "INTEGER"),
        ("gross_revenue_usd", "DOUBLE", "REAL"),
        ("royalty_settlement_usd", "DOUBLE", "REAL"),
        ("withholding_tax_usd", "DOUBLE", "REAL"),
        ("net_licensor_payable_usd", "DOUBLE", "REAL"),
        ("sla_status", "STRING", "TEXT"),
        ("remediation_applied", "BOOLEAN", "INTEGER"),
        ("curated_at", "STRING", "TEXT"),
    ],
    "gold_dq_check_results": [
        ("check_result_id", "STRING", "TEXT"),
        ("ingest_run_id", "STRING", "TEXT"),
        ("batch_id", "STRING", "TEXT"),
        ("rule_id", "STRING", "TEXT"),
        ("rule_name", "STRING", "TEXT"),
        ("dimension", "STRING", "TEXT"),
        ("target_feed", "STRING", "TEXT"),
        ("failure_category", "STRING", "TEXT"),
        ("severity", "STRING", "TEXT"),
        ("records_evaluated", "INT", "INTEGER"),
        ("records_passed", "INT", "INTEGER"),
        ("records_failed", "INT", "INTEGER"),
        ("pass_rate", "DOUBLE", "REAL"),
        ("threshold", "DOUBLE", "REAL"),
        ("status", "STRING", "TEXT"),
        ("sample_failed_ids", "STRING", "TEXT"),
        ("details", "STRING", "TEXT"),
        ("checked_at", "STRING", "TEXT"),
    ],
    "gold_reconciliation_audit": [
        ("recon_id", "STRING", "TEXT"),
        ("ingest_run_id", "STRING", "TEXT"),
        ("batch_id", "STRING", "TEXT"),
        ("source_feed", "STRING", "TEXT"),
        ("file_records_count", "INT", "INTEGER"),
        ("bronze_ingested_count", "INT", "INTEGER"),
        ("bronze_idempotent_skipped_count", "INT", "INTEGER"),
        ("silver_valid_count", "INT", "INTEGER"),
        ("silver_dedup_dropped_count", "INT", "INTEGER"),
        ("silver_quarantined_count", "INT", "INTEGER"),
        ("gold_curated_count", "INT", "INTEGER"),
        ("row_conservation_balanced", "BOOLEAN", "INTEGER"),
        ("row_variance", "INT", "INTEGER"),
        ("bronze_gross_revenue_usd", "DOUBLE", "REAL"),
        ("silver_valid_revenue_usd", "DOUBLE", "REAL"),
        ("silver_dedup_revenue_usd", "DOUBLE", "REAL"),
        ("silver_quarantine_revenue_usd", "DOUBLE", "REAL"),
        ("financial_conservation_balanced", "BOOLEAN", "INTEGER"),
        ("financial_variance_usd", "DOUBLE", "REAL"),
        ("recon_status", "STRING", "TEXT"),
        ("audited_at", "STRING", "TEXT"),
    ],
    "gold_pipeline_runs": [
        ("ingest_run_id", "STRING", "TEXT"),
        ("batch_id", "STRING", "TEXT"),
        ("run_mode", "STRING", "TEXT"),
        ("status", "STRING", "TEXT"),
        ("dominant_failure_category", "STRING", "TEXT"),
        ("dq_overall_pass_rate", "DOUBLE", "REAL"),
        ("records_in_batch", "INT", "INTEGER"),
        ("records_valid_gold", "INT", "INTEGER"),
        ("records_quarantined", "INT", "INTEGER"),
        ("records_dedup_or_skipped", "INT", "INTEGER"),
        ("revenue_curated_usd", "DOUBLE", "REAL"),
        ("revenue_at_risk_usd", "DOUBLE", "REAL"),
        ("batch_anomaly_score", "DOUBLE", "REAL"),
        ("batch_is_anomalous", "BOOLEAN", "INTEGER"),
        ("freshness_max_lag_hours", "DOUBLE", "REAL"),
        ("started_at", "STRING", "TEXT"),
        ("completed_at", "STRING", "TEXT"),
        ("duration_sec", "DOUBLE", "REAL"),
    ],
    "pipeline_structured_logs": [
        ("log_id", "STRING", "TEXT"),
        ("ingest_run_id", "STRING", "TEXT"),
        ("batch_id", "STRING", "TEXT"),
        ("stage", "STRING", "TEXT"),
        ("level", "STRING", "TEXT"),
        ("event_code", "STRING", "TEXT"),
        ("failure_category", "STRING", "TEXT"),
        ("message", "STRING", "TEXT"),
        ("context_json", "STRING", "TEXT"),
        ("logged_at", "STRING", "TEXT"),
    ],
    "gold_exception_risk_scores": [
        ("exception_id", "STRING", "TEXT"),
        ("trace_id", "STRING", "TEXT"),
        ("record_id", "STRING", "TEXT"),
        ("batch_id", "STRING", "TEXT"),
        ("ingest_run_id", "STRING", "TEXT"),
        ("partner_id", "STRING", "TEXT"),
        ("failure_category", "STRING", "TEXT"),
        ("unmapped_code", "STRING", "TEXT"),
        ("revenue_at_risk_usd", "DOUBLE", "REAL"),
        ("hierarchy_blast_radius", "INT", "INTEGER"),
        ("regulatory_rating_flag", "INT", "INTEGER"),
        ("batch_defect_zscore", "DOUBLE", "REAL"),
        ("freshness_lag_hours", "DOUBLE", "REAL"),
        ("is_unmapped_reference", "INT", "INTEGER"),
        ("isolation_forest_score", "DOUBLE", "REAL"),
        ("statistical_z_score", "DOUBLE", "REAL"),
        ("operational_risk_score", "DOUBLE", "REAL"),
        ("risk_tier", "STRING", "TEXT"),
        ("predicted_high_risk", "INT", "INTEGER"),
        ("ground_truth_high_risk", "INT", "INTEGER"),
        ("top_contributing_factors", "STRING", "TEXT"),
        ("scored_at", "STRING", "TEXT"),
    ],
    "gold_batch_anomaly_scores": [
        ("batch_id", "STRING", "TEXT"),
        ("ingest_run_id", "STRING", "TEXT"),
        ("defect_rate", "DOUBLE", "REAL"),
        ("duplicate_rate", "DOUBLE", "REAL"),
        ("schema_drift_rate", "DOUBLE", "REAL"),
        ("unmapped_ref_rate", "DOUBLE", "REAL"),
        ("freshness_p95_lag_hours", "DOUBLE", "REAL"),
        ("revenue_at_risk_share", "DOUBLE", "REAL"),
        ("robust_z_max", "DOUBLE", "REAL"),
        ("isolation_anomaly_score", "DOUBLE", "REAL"),
        ("composite_batch_risk_score", "DOUBLE", "REAL"),
        ("is_anomalous", "BOOLEAN", "INTEGER"),
        ("anomaly_drivers", "STRING", "TEXT"),
        ("scored_at", "STRING", "TEXT"),
    ],
    "gold_ds_model_validation": [
        ("eval_id", "STRING", "TEXT"),
        ("model_version", "STRING", "TEXT"),
        ("evaluated_records", "INT", "INTEGER"),
        ("positive_high_risk_count", "INT", "INTEGER"),
        ("precision_score", "DOUBLE", "REAL"),
        ("recall_score", "DOUBLE", "REAL"),
        ("f1_score", "DOUBLE", "REAL"),
        ("roc_auc_score", "DOUBLE", "REAL"),
        ("true_positives", "INT", "INTEGER"),
        ("false_positives", "INT", "INTEGER"),
        ("true_negatives", "INT", "INTEGER"),
        ("false_negatives", "INT", "INTEGER"),
        ("top10_revenue_capture_ml_pct", "DOUBLE", "REAL"),
        ("top10_revenue_capture_fifo_pct", "DOUBLE", "REAL"),
        ("prioritization_lift_pct", "DOUBLE", "REAL"),
        ("validation_notes", "STRING", "TEXT"),
        ("evaluated_at", "STRING", "TEXT"),
    ],
    "gold_incident_summaries": [
        ("incident_id", "STRING", "TEXT"),
        ("ingest_run_id", "STRING", "TEXT"),
        ("batch_id", "STRING", "TEXT"),
        ("severity", "STRING", "TEXT"),
        ("primary_failure_category", "STRING", "TEXT"),
        ("ai_model_used", "STRING", "TEXT"),
        ("generation_mode", "STRING", "TEXT"),
        ("executive_summary", "STRING", "TEXT"),
        ("root_cause_diagnosis", "STRING", "TEXT"),
        ("business_impact_summary", "STRING", "TEXT"),
        ("recommended_next_action", "STRING", "TEXT"),
        ("supporting_metrics_json", "STRING", "TEXT"),
        ("grounded_citations_json", "STRING", "TEXT"),
        ("requires_human_approval", "BOOLEAN", "INTEGER"),
        ("created_at", "STRING", "TEXT"),
    ],
    "governance_approval_audit": [
        ("action_id", "STRING", "TEXT"),
        ("batch_id", "STRING", "TEXT"),
        ("related_incident_id", "STRING", "TEXT"),
        ("action_type", "STRING", "TEXT"),
        ("execution_mode", "STRING", "TEXT"),
        ("approval_status", "STRING", "TEXT"),
        ("proposed_change_json", "STRING", "TEXT"),
        ("impact_preview_json", "STRING", "TEXT"),
        ("before_state_json", "STRING", "TEXT"),
        ("after_state_json", "STRING", "TEXT"),
        ("requested_by", "STRING", "TEXT"),
        ("approver", "STRING", "TEXT"),
        ("approval_reason", "STRING", "TEXT"),
        ("created_at", "STRING", "TEXT"),
        ("decided_at", "STRING", "TEXT"),
        ("executed_at", "STRING", "TEXT"),
    ],
}


def _format_sql_literal(val: Any, spark_type: str) -> str:
    if val is None or (isinstance(val, float) and math.isnan(val)):
        return "NULL"
    if spark_type == "BOOLEAN":
        return "TRUE" if bool(val) else "FALSE"
    if spark_type in ("INT", "BIGINT"):
        return str(int(val))
    if spark_type == "DOUBLE":
        return repr(float(val))
    if isinstance(val, (datetime, date)):
        s = val.isoformat()
    else:
        s = str(val)
    escaped = s.replace("\\", "\\\\").replace("'", "''")
    return f"'{escaped}'"


class LakehouseStorage:
    """Unified storage interface for Databricks Unity Catalog and local SQLite test mode."""

    def __init__(self, config: PlatformConfig) -> None:
        self.config = config
        self._sqlite_conn: sqlite3.Connection | None = None
        self._dbx_conn: Any = None
        self._ws_client: Any = None
        self._spark_checked: bool = False
        self._spark_session: Any = None

    @property
    def is_databricks(self) -> bool:
        return self.config.backend_mode.lower() == "databricks"

    def _get_spark_session(self) -> Any:
        """Detect native Databricks Serverless / Job SparkSession when running inside Databricks."""
        if not self._spark_checked:
            self._spark_checked = True
            if os.getenv("DATABRICKS_RUNTIME_VERSION") or "pyspark" in os.sys.modules:
                try:
                    from pyspark.sql import SparkSession

                    self._spark_session = SparkSession.getActiveSession()
                    if self._spark_session is None and os.getenv("DATABRICKS_RUNTIME_VERSION"):
                        self._spark_session = SparkSession.builder.getOrCreate()
                except Exception:
                    self._spark_session = None
        return self._spark_session

    def _get_sqlite(self) -> sqlite3.Connection:
        if self._sqlite_conn is None:
            if str(self.config.sqlite_path) != ":memory:":
                self.config.sqlite_path.parent.mkdir(parents=True, exist_ok=True)
            self._sqlite_conn = sqlite3.connect(str(self.config.sqlite_path), check_same_thread=False)
            self._sqlite_conn.row_factory = sqlite3.Row
        return self._sqlite_conn

    def _build_sdk_config(self) -> Any:
        from databricks.sdk.core import Config

        cli_path = ensure_local_databricks_env() or self.config.databricks_cli_path
        if os.getenv("DATABRICKS_CLIENT_ID") or os.getenv("DATABRICKS_RUNTIME_VERSION"):
            return Config()
        kwargs: dict[str, Any] = {}
        if self.config.profile:
            kwargs["profile"] = self.config.profile
        if cli_path and Path(cli_path).is_file():
            kwargs["databricks_cli_path"] = cli_path
        return Config(**kwargs)

    def get_workspace_client(self) -> Any:
        if self._ws_client is None:
            from databricks.sdk import WorkspaceClient

            self._ws_client = WorkspaceClient(config=self._build_sdk_config())
        return self._ws_client

    def resolve_warehouse_id(self) -> str:
        if os.getenv("DATABRICKS_WAREHOUSE_ID"):
            return os.environ["DATABRICKS_WAREHOUSE_ID"]
        try:
            w = self.get_workspace_client()
            for wh in w.warehouses.list():
                if wh.name == self.config.warehouse_name and wh.id:
                    self.config.warehouse_id = wh.id
                    return wh.id
        except Exception:
            pass
        return self.config.warehouse_id

    def _get_dbx_conn(self, obo_access_token: str | None = None) -> Any:
        from databricks import sql

        cfg = self._build_sdk_config()
        wh_id = self.resolve_warehouse_id()
        hostname = (cfg.host or self.config.workspace_host).replace("https://", "").replace("http://", "").rstrip("/")
        if obo_access_token:
            return sql.connect(
                server_hostname=hostname,
                http_path=f"/sql/1.0/warehouses/{wh_id}",
                access_token=obo_access_token,
            )
        if self._dbx_conn is None:
            self._dbx_conn = sql.connect(
                server_hostname=hostname,
                http_path=f"/sql/1.0/warehouses/{wh_id}",
                credentials_provider=lambda: cfg.authenticate,
            )
        return self._dbx_conn

    def table_ref(self, table_name: str) -> str:
        if self.is_databricks:
            target_schema = self.config.schema_for_table(table_name)
            return f"`{self.config.catalog}`.`{target_schema}`.`{table_name}`"
        return table_name

    def execute(self, statement: str, params: tuple[Any, ...] | None = None) -> None:
        if self.is_databricks:
            spark = self._get_spark_session()
            if spark is not None:
                spark.sql(statement)
                return
            conn = self._get_dbx_conn()
            with conn.cursor() as cur:
                cur.execute(statement)
        else:
            conn = self._get_sqlite()
            cur = conn.cursor()
            if params:
                cur.execute(statement, params)
            else:
                cur.execute(statement)
            conn.commit()

    def query_df(self, query: str) -> pd.DataFrame:
        if self.is_databricks:
            spark = self._get_spark_session()
            if spark is not None:
                return spark.sql(query).toPandas()
            conn = self._get_dbx_conn()
            with conn.cursor() as cur:
                cur.execute(query)
                rows = cur.fetchall()
                cols = [desc[0] for desc in cur.description] if cur.description else []
                return pd.DataFrame(rows, columns=cols)
        else:
            conn = self._get_sqlite()
            return pd.read_sql_query(query, conn)

    def bootstrap_schema_and_tables(self, reset: bool = False) -> None:
        """Create dedicated Bronze, Silver, and Gold schemas + raw_landing UC Volume + all Delta tables."""
        if self.is_databricks:
            schema_comments = {
                self.config.bronze_schema: "Bronze Medallion Layer: Immutable raw ERP/CRM reference extracts, partner NDJSON streams, and raw_landing UC Volume",
                self.config.silver_schema: "Silver Medallion Layer: Declarative DQ rules, validated hierarchies, canonical code crosswalks, harmonized events, and quarantine",
                self.config.gold_schema: "Gold Medallion Layer: Curated media analytics, 100% reconciliation proof, DS risk/anomaly scoring, AI incident summaries, and governance audit",
            }
            for layer_schema in self.config.medallion_schemas:
                cmt = schema_comments.get(layer_schema, "").replace("'", "''")
                self.execute(f"CREATE SCHEMA IF NOT EXISTS `{self.config.catalog}`.`{layer_schema}` COMMENT '{cmt}'")
            self.execute(
                f"CREATE VOLUME IF NOT EXISTS `{self.config.catalog}`.`{self.config.bronze_schema}`.`{self.config.volume}`"
            )
            for tname, cols in TABLE_SCHEMAS.items():
                fq = self.table_ref(tname)
                col_defs = ", ".join(f"`{cname}` {stype}" for cname, stype, _ in cols)
                if reset:
                    self.execute(f"CREATE OR REPLACE TABLE {fq} ({col_defs}) USING DELTA")
                else:
                    self.execute(f"CREATE TABLE IF NOT EXISTS {fq} ({col_defs}) USING DELTA")
        else:
            conn = self._get_sqlite()
            cur = conn.cursor()
            for tname, cols in TABLE_SCHEMAS.items():
                if reset:
                    cur.execute(f"DROP TABLE IF EXISTS {tname}")
                col_defs = ", ".join(f"{cname} {ltype}" for cname, _, ltype in cols)
                cur.execute(f"CREATE TABLE IF NOT EXISTS {tname} ({col_defs})")
            conn.commit()

    def init_schema_and_tables(self, reset: bool = False) -> None:
        self.bootstrap_schema_and_tables(reset=reset)

    def upload_batch_to_volume(self, batch_dir: Path, batch_id: str) -> list[str]:
        """Upload local batch files to UC Volume /Volumes/amit_kundu/bronze/raw_landing/<batch_id>/."""
        uploaded_paths: list[str] = []
        vol_root_path = Path(self.config.volume_root)
        use_posix_volume = self.is_databricks and os.name != "nt" and vol_root_path.exists()
        for fpath in sorted(batch_dir.iterdir()):
            if not fpath.is_file():
                continue
            target_uri = f"{self.config.volume_root}/{batch_id}/{fpath.name}"
            if self.is_databricks:
                data = fpath.read_bytes()
                if use_posix_volume:
                    dest = Path(target_uri)
                    dest.parent.mkdir(parents=True, exist_ok=True)
                    dest.write_bytes(data)
                else:
                    w = self.get_workspace_client()
                    w.files.upload(target_uri, io.BytesIO(data), overwrite=True)
            uploaded_paths.append(target_uri)
        return uploaded_paths

    def delete_where(self, table_name: str, where_clause: str) -> None:
        fq = self.table_ref(table_name)
        self.execute(f"DELETE FROM {fq} WHERE {where_clause}")

    def truncate_table(self, table_name: str) -> None:
        fq = self.table_ref(table_name)
        self.execute(f"DELETE FROM {fq}")

    def insert_rows(self, table_name: str, rows: list[dict[str, Any]], chunk_size: int = 120) -> int:
        if not rows:
            return 0
        schema_cols = TABLE_SCHEMAS[table_name]
        col_names = [c[0] for c in schema_cols]

        if not self.is_databricks:
            conn = self._get_sqlite()
            placeholders = ", ".join("?" for _ in col_names)
            sql_stmt = f"INSERT INTO {table_name} ({', '.join(col_names)}) VALUES ({placeholders})"
            tuples = []
            for r in rows:
                t = []
                for cname, stype, _ in schema_cols:
                    v = r.get(cname)
                    if stype == "BOOLEAN" and v is not None:
                        v = 1 if bool(v) else 0
                    t.append(v)
                tuples.append(tuple(t))
            conn.executemany(sql_stmt, tuples)
            conn.commit()
            return len(rows)

        fq = self.table_ref(table_name)
        quoted_cols = ", ".join(f"`{c}`" for c in col_names)
        for start in range(0, len(rows), chunk_size):
            batch = rows[start : start + chunk_size]
            value_groups = []
            for r in batch:
                vals = [_format_sql_literal(r.get(cname), stype) for cname, stype, _ in schema_cols]
                value_groups.append(f"({', '.join(vals)})")
            stmt = f"INSERT INTO {fq} ({quoted_cols}) VALUES {', '.join(value_groups)}"
            self.execute(stmt)
        return len(rows)

    def close(self) -> None:
        if self._sqlite_conn is not None:
            self._sqlite_conn.close()
            self._sqlite_conn = None
        if self._dbx_conn is not None:
            self._dbx_conn.close()
            self._dbx_conn = None
