"""Centralized configuration for the Media Reference & Operational Harmonization Lakehouse."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_DQ_RULES_PATH = REPO_ROOT / "config" / "platform_dq_rules.yaml"
DEFAULT_SAMPLE_BATCHES_DIR = REPO_ROOT / "data" / "platform_batches"
LOCAL_TOOLS_BIN_DIR = REPO_ROOT / ".tools" / "bin"
LOCAL_DATABRICKS_EXE = LOCAL_TOOLS_BIN_DIR / "databricks.exe"
LOCAL_CA_BUNDLE = REPO_ROOT / ".tools" / "ca-bundle.pem"

BRONZE_TABLES = frozenset(
    {
        "bronze_reference_extracts",
        "bronze_partner_events",
    }
)

SILVER_TABLES = frozenset(
    {
        "meta_dq_rules",
        "silver_dim_territory_hierarchy",
        "silver_dim_channel_hierarchy",
        "silver_code_crosswalk",
        "silver_media_events_valid",
        "silver_quarantine_exceptions",
    }
)

GOLD_TABLES = frozenset(
    {
        "gold_dim_reference_hierarchy",
        "gold_media_ops_curated",
        "gold_dq_check_results",
        "gold_reconciliation_audit",
        "gold_pipeline_runs",
        "pipeline_structured_logs",
        "gold_exception_risk_scores",
        "gold_batch_anomaly_scores",
        "gold_ds_model_validation",
        "gold_incident_summaries",
        "governance_approval_audit",
    }
)


def ensure_local_databricks_env() -> str | None:
    """Configure local Windows CLI path & TLS CA bundle automatically when present."""
    cli_path = os.getenv("DATABRICKS_CLI_PATH")
    if LOCAL_TOOLS_BIN_DIR.is_dir():
        bin_str = str(LOCAL_TOOLS_BIN_DIR)
        current_path = os.environ.get("PATH", "")
        if bin_str.lower() not in current_path.lower():
            os.environ["PATH"] = f"{bin_str}{os.pathsep}{current_path}"
    if not cli_path and LOCAL_DATABRICKS_EXE.is_file():
        cli_path = str(LOCAL_DATABRICKS_EXE)
    if LOCAL_CA_BUNDLE.is_file():
        ca_str = str(LOCAL_CA_BUNDLE)
        os.environ.setdefault("SSL_CERT_FILE", ca_str)
        os.environ.setdefault("REQUESTS_CA_BUNDLE", ca_str)
    return cli_path


@dataclass
class PlatformConfig:
    """Configuration parameterized by environment variables or explicit arguments."""

    catalog: str = field(default_factory=lambda: os.getenv("DATABRICKS_CATALOG", "amit_kundu"))
    bronze_schema: str = field(default_factory=lambda: os.getenv("DATABRICKS_BRONZE_SCHEMA", "bronze"))
    silver_schema: str = field(default_factory=lambda: os.getenv("DATABRICKS_SILVER_SCHEMA", "silver"))
    gold_schema: str = field(default_factory=lambda: os.getenv("DATABRICKS_GOLD_SCHEMA", "gold"))
    volume: str = field(default_factory=lambda: os.getenv("DATABRICKS_VOLUME", "raw_landing"))
    warehouse_name: str = field(default_factory=lambda: os.getenv("DATABRICKS_WAREHOUSE_NAME", "amit_kundu"))
    warehouse_id: str = field(default_factory=lambda: os.getenv("DATABRICKS_WAREHOUSE_ID", "382502c37179ac03"))
    profile: str | None = field(default_factory=lambda: os.getenv("DATABRICKS_CONFIG_PROFILE"))
    databricks_cli_path: str | None = field(default_factory=ensure_local_databricks_env)
    workspace_host: str = field(
        default_factory=lambda: os.getenv("DATABRICKS_HOST", "https://dbc-a1adf718-02a7.cloud.databricks.com")
    )
    ai_gateway_base_url: str = field(
        default_factory=lambda: os.getenv(
            "DATABRICKS_AI_GATEWAY_URL",
            "https://dbc-a1adf718-02a7.cloud.databricks.com/ai-gateway/mlflow/v1",
        )
    )
    ai_model_candidates: list[str] = field(
        default_factory=lambda: [
            os.getenv("DATABRICKS_AI_MODEL", "system.ai.claude-sonnet-5-5"),
            "system.ai.claude-haiku-5-5",
            "system.ai.gpt-6-3-astra",
            "system.ai.gpt-6-2-sol",
        ]
    )
    dq_rules_path: Path = DEFAULT_DQ_RULES_PATH
    sample_batches_dir: Path = DEFAULT_SAMPLE_BATCHES_DIR
    backend_mode: str = field(default_factory=lambda: os.getenv("LAKEHOUSE_BACKEND", "databricks"))
    sqlite_path: Path = field(default_factory=lambda: REPO_ROOT / "data" / "platform_lakehouse.db")

    def __post_init__(self) -> None:
        ensure_local_databricks_env()
        if self.catalog != "amit_kundu":
            raise ValueError(
                f"Governance constraint violated: catalog must be strictly 'amit_kundu', got '{self.catalog}'."
            )

    @property
    def medallion_schemas(self) -> tuple[str, str, str]:
        return (self.bronze_schema, self.silver_schema, self.gold_schema)

    @property
    def fq_schemas(self) -> dict[str, str]:
        return {
            "bronze": f"{self.catalog}.{self.bronze_schema}",
            "silver": f"{self.catalog}.{self.silver_schema}",
            "gold": f"{self.catalog}.{self.gold_schema}",
        }

    @property
    def volume_root(self) -> str:
        return f"/Volumes/{self.catalog}/{self.bronze_schema}/{self.volume}"

    def schema_for_table(self, table_name: str) -> str:
        """Deterministically route every Lakehouse table to its dedicated Medallion schema."""
        if table_name in BRONZE_TABLES or table_name.startswith("bronze_"):
            return self.bronze_schema
        if table_name in SILVER_TABLES or table_name.startswith("silver_") or table_name.startswith("meta_"):
            return self.silver_schema
        if table_name in GOLD_TABLES or table_name.startswith("gold_"):
            return self.gold_schema
        raise ValueError(f"Unmapped Medallion layer for table '{table_name}'.")

    def fq_table(self, table_name: str) -> str:
        return f"{self.catalog}.{self.schema_for_table(table_name)}.{table_name}"

    def load_dq_config(self) -> dict[str, Any]:
        with open(self.dq_rules_path, "r", encoding="utf-8") as fh:
            return yaml.safe_load(fh)
