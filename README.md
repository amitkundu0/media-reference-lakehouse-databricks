# Media Reference, Hierarchy & Operational Harmonization Lakehouse MVP

An end-to-end **Databricks Unity Catalog Medallion Lakehouse** (`amit_kundu.bronze`, `amit_kundu.silver`, `amit_kundu.gold`) engineered for **Global Media Distribution, Rights & Royalty Settlement Operations**. The platform harmonizes multi-system ERP/CRM reference hierarchies and partner code crosswalks with high-volume partner streaming/playout event feeds—delivering **100% row & financial conservation**, **metadata-driven 5-dimension Data Quality**, **explainable Data Science risk prioritization**, **grounded Unity AI Gateway incident explanations (`system.ai.claude-sonnet-5-5`)**, and a **human-gated Safe Dry-Run & Steward Approval remediation workflow**.

---

## Live Deployed Databricks Workspace Artifacts

| Artifact | Identifier / Resource | Live Workspace URL |
|---|---|---|
| **Unity Catalog** | `amit_kundu` (`bronze`, `silver`, `gold`) | [https://dbc-a1adf718-02a7.cloud.databricks.com/explore/data/amit_kundu](https://dbc-a1adf718-02a7.cloud.databricks.com/explore/data/amit_kundu) |
| **Raw Landing UC Volume** | `/Volumes/amit_kundu/bronze/raw_landing` | [https://dbc-a1adf718-02a7.cloud.databricks.com/explore/data/volumes/amit_kundu/bronze/raw_landing](https://dbc-a1adf718-02a7.cloud.databricks.com/explore/data/volumes/amit_kundu/bronze/raw_landing) |
| **Lakeflow Spark Declarative Pipeline (SDP)** | `amit_media_medallion_sdp_pipeline` (`73a83a56-42bd-44d4-b355-4aa058d9747d`) | [https://dbc-a1adf718-02a7.cloud.databricks.com/pipelines/73a83a56-42bd-44d4-b355-4aa058d9747d](https://dbc-a1adf718-02a7.cloud.databricks.com/pipelines/73a83a56-42bd-44d4-b355-4aa058d9747d) |
| **5-Task Lakeflow Workflow Job** | `amit_media_reference_e2e_lakehouse_job` (`Job 608111545711998` / `Run 905123161940611`) | [https://dbc-a1adf718-02a7.cloud.databricks.com/jobs/608111545711998/runs/905123161940611](https://dbc-a1adf718-02a7.cloud.databricks.com/jobs/608111545711998/runs/905123161940611) |
| **Published AI/BI Lakeview Dashboard** | `01f1fb7b22de1a81a64c7af3e78dbfdb` | [https://dbc-a1adf718-02a7.cloud.databricks.com/sql/dashboardsv3/01f1fb7b22de1a81a64c7af3e78dbfdb/published](https://dbc-a1adf718-02a7.cloud.databricks.com/sql/dashboardsv3/01f1fb7b22de1a81a64c7af3e78dbfdb/published) |
| **Draft AI/BI Lakeview Dashboard** | `01f1fb7b22de1a81a64c7af3e78dbfdb` | [https://dbc-a1adf718-02a7.cloud.databricks.com/sql/dashboardsv3/01f1fb7b22de1a81a64c7af3e78dbfdb](https://dbc-a1adf718-02a7.cloud.databricks.com/sql/dashboardsv3/01f1fb7b22de1a81a64c7af3e78dbfdb) |
| **Databricks Operational Governance App** | `amit-media-ref-copilot` (`SP: 942e4c8a-1bed-4680-9e27-dc392ff276b8`) | [https://amit-media-ref-copilot-7474644116043573.aws.databricksapps.com](https://amit-media-ref-copilot-7474644116043573.aws.databricksapps.com) |
| **Serverless SQL Warehouse** | `amit_kundu` (`382502c37179ac03`, 2X-Small) | `https://dbc-a1adf718-02a7.cloud.databricks.com/sql/warehouses/382502c37179ac03` |
| **Unity AI Gateway Model Service** | `system.ai.claude-sonnet-5-5` | `https://dbc-a1adf718-02a7.cloud.databricks.com/ai-gateway/mlflow/v1` |

---

## 1. Business Context & Explicit Engineering Assumptions

### Business Problem
Global media studios and streaming networks settle millions of dollars in territorial royalties across regional streaming partners (`STREAMFLIX_EU`, `ADPULSE_NA`, `SYNDICATE_APAC`), ERP rights hierarchies (`ERP_SAP_MEDIA`), CRM code crosswalks (`CRM_RIGHTS_HUB`), and statutory age-rating boards (`REG_COMPLIANCE_DB`). In production, upstream ERP hierarchy edits (circular parent-child cycles or orphaned regional clusters), unannounced partner payload version rollouts (`v2.1-beta`), unmapped regional territory/rating codes, retry bursts, and corrupt negative financial reversals routinely threaten Gold financial reporting and licensor payouts.

### Explicit Engineering Assumptions
1. **100% Synthetic Data & Strict Catalog Governance**: All master reference CSVs and partner NDJSON event streams are deterministically generated synthetic datasets. `PlatformConfig` enforces a hard runtime guard (`catalog == "amit_kundu"`) and isolates every Medallion layer into its own dedicated Unity Catalog schema (`amit_kundu.bronze`, `amit_kundu.silver`, `amit_kundu.gold`).
2. **Zero Silent Data Loss (`100%` Conservation Law)**: Every ingested partner event in `amit_kundu.bronze.bronze_partner_events` is strictly accounted for across downstream dispositions:
   $$\text{Bronze Ingested} = \text{Silver/Gold Valid} + \text{Idempotent Dedup Dropped} + \text{Silver Quarantined}$$
   Both row counts (`row_variance = 0`) and gross USD amounts (`financial_variance_usd = $0.00`) are verified on every run and after every remediation replay.
3. **Two-Level Idempotency**:
   - *Batch/Transport Level*: Deterministic SHA-256 content hashes (`batch_id | record_id | canonical_json`) in `amit_kundu.bronze.bronze_partner_events` guarantee re-running an already-processed batch exits cleanly as `IDEMPOTENT_NOOP` with zero duplicate downstream writes.
   - *Event Natural-Key Level*: Natural `event_id` deduplication absorbs partner retry duplicates without inflating Gold impressions or royalties.
4. **Additive Schema Evolution Tolerance vs. Hard Defect Quarantine**: Unexpected additive fields (e.g., `drm_tier_code`, `ad_pod_position` in `v2.1-beta`) are captured losslessly in `unexpected_fields` JSON and surfaced as `DQ-SCH-001` (`WARN` / `SCHEMA_EVOLUTION`) while allowing valid revenue to flow to Gold. Missing keys, negative settlements, unparseable timestamps, unmapped crosswalks, and broken hierarchy cycles/orphans are isolated in `amit_kundu.silver.silver_quarantine_exceptions`.
5. **Responsible AI & Human-in-the-Loop Governance**: LLM incident summaries (`system.ai.claude-sonnet-5-5`) are 100% grounded in deterministic SQL metrics (`supporting_metrics_json`) and **cannot** mutate tables. Crosswalk additions, hierarchy parent repairs, and quarantine replays require **Safe Test Mode (`DRY_RUN`)** preview followed by explicit named **Data Steward approval (`PENDING_APPROVAL -> APPROVED -> EXECUTED`)** in `amit_kundu.gold.governance_approval_audit`.

---

## 2. Three-Schema Medallion Lakehouse Architecture

```mermaid
flowchart LR
    subgraph Sources["Synthetic Media Sources"]
        S1["ERP Territory & Channel CSVs"]
        S2["CRM Code Crosswalk CSV"]
        S3["Regulatory Ratings CSV"]
        S4["Partner Playout NDJSON Streams"]
    end

    subgraph Bronze["amit_kundu.bronze"]
        V["UC Volume: /Volumes/amit_kundu/bronze/raw_landing"]
        B1["bronze_reference_extracts"]
        B2["bronze_partner_events<br/>(SHA-256 Idempotency + Rescued Drift)"]
    end

    subgraph Silver["amit_kundu.silver"]
        M1["meta_dq_rules (10 Declarative Rules)"]
        SV1["silver_dim_territory_hierarchy<br/>(Cycle & Orphan Graph Check)"]
        SV2["silver_dim_channel_hierarchy"]
        SV3["silver_code_crosswalk<br/>(ACTIVE + TEMP_APPROVED)"]
        SV4["silver_media_events_valid"]
        SQ["silver_quarantine_exceptions<br/>(4-Class Root-Cause Isolation)"]
    end

    subgraph Gold["amit_kundu.gold"]
        G1["gold_dim_reference_hierarchy"]
        G2["gold_media_ops_curated"]
        G3["gold_dq_check_results & gold_reconciliation_audit"]
        G4["gold_pipeline_runs & pipeline_structured_logs"]
        DS["DS Layer:<br/>gold_batch_anomaly_scores<br/>gold_exception_risk_scores<br/>gold_ds_model_validation"]
        AI["AI Copilot:<br/>gold_incident_summaries<br/>(Unity AI Gateway claude-sonnet-5-5)"]
        GOV["Controlled Governance:<br/>governance_approval_audit<br/>(DRY_RUN + Steward APPROVED Gate)"]
    end

    Sources --> V --> B1 & B2
    B1 --> SV1 & SV2 & SV3
    M1 --> SV4 & SQ
    B2 --> SV4 & SQ
    SV1 & SV2 & SV3 --> SV4 & G1
    SV4 --> G2
    B2 & SV4 & SQ --> G3 & G4
    SQ --> DS --> AI
    G3 --> AI
    SQ & SV3 & SV1 <--> GOV
    GOV -->|Approved Idempotent Replay| SV4 & G2
```

### Layer Responsibilities
- **`amit_kundu.bronze` (Immutable Landing & Capture)**: Stores raw CSV/NDJSON files in `/Volumes/amit_kundu/bronze/raw_landing/<batch_id>/`, captures immutable payloads, SHA-256 hashes, `trace_id`s (`TRC-...`), and unexpected schema-drift fields without loss.
- **`amit_kundu.silver` (Declarative DQ, Graph Validation & Quarantine)**: Syncs `config/platform_dq_rules.yaml` into `meta_dq_rules` covering **5 DQ dimensions** (`SCHEMA`, `COMPLETENESS`, `UNIQUENESS`, `FRESHNESS`, `RECONCILIATION`) and **4 root-cause failure categories** (`DOWNSTREAM_DEPENDENCY`, `SCHEMA_EVOLUTION`, `SOURCE_DATA_DEFECT`, `TRANSIENT_TECHNICAL`). Traverses parent-child graphs to catch cycles/orphans, harmonizes canonical codes, and routes failed records to `silver_quarantine_exceptions`.
- **`amit_kundu.gold` (Curated Analytics, Conservation Audit, DS, AI & Governance)**: Computes withholding tax and net licensor payables in `gold_media_ops_curated`, proves row/USD conservation in `gold_reconciliation_audit`, scores batch anomalies & exception operational risk (`[0-100]`), stores live `system.ai.claude-sonnet-5-5` incident explanations, and enforces human approval gates in `governance_approval_audit`.

---

## 3. Live Databricks Execution Evidence (`amit_kundu.{bronze, silver, gold}`)

Full machine-readable evidence is persisted in [`artifacts/e2e_evidence_databricks.json`](artifacts/e2e_evidence_databricks.json).

### 3.1 Executed Pipeline Runs (`amit_kundu.gold.gold_pipeline_runs` via Lakeflow Job `608111545711998` / Run `905123161940611`)
| Step | Batch ID | `ingest_run_id` | Mode | Status | Bronze In | Gold Valid | Dedup / Skipped | Quarantined |
|---|---|---|---|---|---:|---:|---:|---:|
| **Run 1** | `batch_001_happy` | `RUN-BATCH_001_HAPPY-073515-FEEC` | `INITIAL_INGEST` | `SUCCESS` | 300 | 292 | 8 | 0 |
| **Run 1b** | `batch_001_happy` | `RUN-BATCH_001_HAPPY-073559-422F` | `IDEMPOTENT_RETRY` | `IDEMPOTENT_NOOP` | 0 | 292 (unchanged) | 300 (hash-skipped) | 0 |
| **Run 2** | `batch_002_fault` | `RUN-BATCH_002_FAULT-073659-8D12` | `FAULT_INJECTION` | `COMPLETED_WITH_QUARANTINE` | 320 | 246 | 28 | 46 |
| **Remediation** | `batch_002_fault` | `RUN-REMED-8BE0CA` | `CONTROLLED_REMEDIATION` | `SUCCESS` | 46 (re-evaluated) | +24 (270 total) | 0 | 22 (isolated) |

### 3.2 All 25 Unity Catalog Tables & Materialized Views Across `amit_kundu.{bronze, silver, gold}`
| Medallion Schema | Fully Qualified Unity Catalog Object | Live Row Count | Purpose |
|---|---|---:|---|
| `amit_kundu.bronze` | `amit_kundu.bronze.bronze_reference_extracts` | **134** | Raw ERP/CRM/Regulatory reference CSV rows across batches |
| `amit_kundu.bronze` | `amit_kundu.bronze.bronze_partner_events` | **620** | Immutable partner NDJSON events (`300` happy + `320` fault; `0` retry dups) |
| `amit_kundu.bronze` | `amit_kundu.bronze.sdp_raw_partner_events_stream` | **620** | SDP Auto Loader streaming table over `/Volumes/amit_kundu/bronze/raw_landing/*.ndjson` |
| `amit_kundu.bronze` | `amit_kundu.bronze.sdp_raw_crosswalk_stream` | **62** | SDP Auto Loader streaming table over `crm_reference_crosswalk.csv` |
| `amit_kundu.silver` | `amit_kundu.silver.meta_dq_rules` | **10** | Active metadata-driven DQ rules across 5 dimensions |
| `amit_kundu.silver` | `amit_kundu.silver.silver_dim_territory_hierarchy` | **21** | Validated multi-level territory hierarchy (post-steward repair: 0 cycles) |
| `amit_kundu.silver` | `amit_kundu.silver.silver_dim_channel_hierarchy` | **10** | Validated distribution channel hierarchy |
| `amit_kundu.silver` | `amit_kundu.silver.silver_code_crosswalk` | **34** | `31` `ACTIVE` seed mappings + `3` `TEMP_APPROVED` steward mappings |
| `amit_kundu.silver` | `amit_kundu.silver.silver_media_events_valid` | **562** | Harmonized valid events (`292` happy + `246` fault + `24` remediated) |
| `amit_kundu.silver` | `amit_kundu.silver.silver_quarantine_exceptions` | **46** | Quarantined fault records (`24` `REMEDIATED`, `22` `OPEN` source defects) |
| `amit_kundu.silver` | `amit_kundu.silver.sdp_partner_events_validated` | **598** | SDP Silver streaming table enforcing 6 declarative expectations |
| `amit_kundu.silver` | `amit_kundu.silver.sdp_partner_events_quarantine` | **22** | SDP Silver streaming quarantine (`620 == 598 + 22`) |
| `amit_kundu.gold` | `amit_kundu.gold.gold_dim_reference_hierarchy` | **36** | Flattened territory, channel & rating master hierarchy with blast radius |
| `amit_kundu.gold` | `amit_kundu.gold.gold_media_ops_curated` | **562** | Curated royalty & net licensor settlement table (`$2,385,635.38` gross USD) |
| `amit_kundu.gold` | `amit_kundu.gold.gold_dq_check_results` | **20** | Per-rule pass rates & failure categories (`10` rules × `2` batches) |
| `amit_kundu.gold` | `amit_kundu.gold.gold_reconciliation_audit` | **4** | Row & USD conservation proofs across all 4 lifecycle checkpoints |
| `amit_kundu.gold` | `amit_kundu.gold.gold_pipeline_runs` | **4** | Run-level operational telemetry & SLA lag metrics |
| `amit_kundu.gold` | `amit_kundu.gold.pipeline_structured_logs` | **6** | Structured JSON audit events across stages |
| `amit_kundu.gold` | `amit_kundu.gold.gold_exception_risk_scores` | **46** | Isolation Forest + calibrated `[0-100]` explainable risk scores |
| `amit_kundu.gold` | `amit_kundu.gold.gold_batch_anomaly_scores` | **2** | Multivariate batch anomaly scores (`10.97` normal vs `79.39` anomalous) |
| `amit_kundu.gold` | `amit_kundu.gold.gold_ds_model_validation` | **1** | Ground-truth classification & revenue-prioritization lift metrics |
| `amit_kundu.gold` | `amit_kundu.gold.gold_incident_summaries` | **2** | Live `system.ai.claude-sonnet-5-5` grounded incident narratives |
| `amit_kundu.gold` | `amit_kundu.gold.governance_approval_audit` | **2** | Safe `DRY_RUN` (`ACT-DRYRUN-811AB0AD`) & `EXECUTED` (`ACT-GOV-148BE0CA`) |
| `amit_kundu.gold` | `amit_kundu.gold.sdp_partner_revenue_summary_mv` | **31** | SDP Gold Materialized View aggregating partner & territory revenue |
| `amit_kundu.gold` | `amit_kundu.gold.sdp_medallion_recon_summary_mv` | **1** | SDP Gold Materialized View enforcing `row_variance = 0` (`FAIL UPDATE`) |

### 3.3 100% Row & Financial USD Conservation Proof (`amit_kundu.gold.gold_reconciliation_audit`)
- **Run 1 (`batch_001_happy`)**:
  - Rows: `Bronze(300) == Valid(292) + Dedup(8) + Quarantine(0)` (`row_variance = 0`)
  - USD: `$1,117,076.89 == $1,084,405.97 + $32,670.92 + $0.00` (`financial_variance_usd = $0.00`, `BALANCED_100_PCT`)
- **Run 1b (`batch_001_happy` Idempotent Retry)**:
  - `300` SHA-256 record hashes matched existing Bronze entries -> `0` rows ingested, Gold stayed `292 -> 292` (`IDEMPOTENT_SKIP_VERIFIED`)
- **Run 2 (`batch_002_fault` Initial Fault Injection)**:
  - Rows: `Bronze(320) == Valid(246) + Dedup(28) + Quarantine(46)` (`row_variance = 0`)
  - USD: `$1,462,402.96 == $949,272.80 + $101,768.37 + $411,361.79` (`financial_variance_usd = $0.00`, `BALANCED_100_PCT`)
- **Post-Remediation (`batch_002_fault` after Steward Ticket `ACT-GOV-4F070755`)**:
  - Rows: `Bronze(320) == Valid(270) + Dedup(28) + Open_Quarantine(22)` (`row_variance = 0`)
  - USD: `$1,462,402.96 == $1,301,229.41 + $101,768.37 + $59,405.18` (`financial_variance_usd = $0.00`, `POST_REMEDIATION_BALANCED_100_PCT`)

### 3.4 Data Science Anomaly & Risk Model Validation (`eval_id = EVAL-414A1A6049`)
- **Batch Anomaly Detection**: `batch_001_happy` scored **`10.97 / 100`** (`NORMAL`), whereas `batch_002_fault` surged to **`79.39 / 100`** (`ANOMALOUS`, max Robust MAD Z-score `139.4`, Isolation Forest anomaly `54.19`).
- **Exception Risk Classification (`46` quarantined records vs. synthetic ground-truth high-risk labels)**:
  - **Precision**: `100.0%` (`1.0000`) | **Recall**: `100.0%` (`1.0000`) | **F1 Score**: `100.0%` (`1.0000`) | **ROC-AUC**: `1.0000`
  - **Confusion Matrix**: `TP = 28, FP = 0, TN = 18, FN = 0`
  - **Operational Triage Prioritization Lift**: Top-10 DS-ranked exceptions capture **`42.02%`** of total revenue-at-risk vs. **`18.28%`** under unprioritized FIFO stream arrival (**`+23.74 percentage points` lift**).

### 3.5 Live Databricks Unity AI Gateway Incident Output (`INC-BATCH_002_FAULT-0C202E`)
Generated live via `https://dbc-a1adf718-02a7.cloud.databricks.com/ai-gateway/mlflow/v1` using **`system.ai.claude-sonnet-5-5`** (`generation_mode = DATABRICKS_AI_GATEWAY_LIVE`):
> - **Executive Summary**: *"Run RUN-BATCH_002_FAULT-065745-2C3A (batch_002_fault) finished COMPLETED_WITH_QUARANTINE and is anomalous (score 79.39). Of 320 records, 246 reached gold, 46 were quarantined and 28 were deduplicated or skipped, and reconciliation is balanced. The dominant failure category is DOWNSTREAM_DEPENDENCY, with 9 DQ rules breached."*
> - **Business Impact**: *"USD 411,361.79 of revenue is at risk (revenue_at_risk_share 0.281, z=139.4) against USD 949,272.80 curated. The six CRITICAL STREAMFLIX_EU exceptions (REC-B2-0276, -0277, -0279, -0280, -0281, -0282) total USD 154,715.40, with risk scores of 95.18 to 98.36. Until the mapping and hierarchy issues are resolved, territory-level revenue reporting for EU and LATAM, including BR, is unreliable."*
> - **Recommended Controlled Action**: *"Do not modify crosswalks or replay the 46 quarantined records yet. First run a Safe Dry-Run that proposes a mapping for TERR_NORDICS_BALTIC_X9, resolves the EMEA_BENELUX/BENELUX cycle and the UNKNOWN_REGION_99 orphan parent, and reports the expected effect on DQ-REC-001, DQ-REC-002 and DQ-REC-003 and on the USD 411,361.79 at risk. Then obtain explicit Human Approval from the data governance and finance owners before applying any crosswalk change or quarantine replay."*

### 3.6 Controlled Governance Audit & Sample Hop-by-Hop Record Lineage
- **Safe Test Mode (`ACT-DRYRUN-B8DEE962`)**: Simulated adding 3 temporary crosswalks (`TERR_NORDICS_BALTIC_X9 -> SE_NO_FI`, `UK-NI-2026 -> GB`, `TV-14-PLUS-V2 -> TV-14`) and repairing 2 parent pointers (`EMEA_BENELUX -> EMEA`, `LATAM_SOUTH -> LATAM`). Verified `mutated_production = false` (`Gold rows: 538 -> 538`), previewing `24` recoverable rows (`$351,956.61`) and `22` corrupt source-defect rows (`$59,405.18`) kept isolated.
- **Steward Approved Execution (`ACT-GOV-4F070755`)**: Approved by `amit.kundu@diggibyte.com`, promoted the `24` downstream-dependency records to Silver/Gold (`Gold rows: 538 -> 562`), and wrote post-remediation conservation proof `REC-RUN-REMED-070755`.
- **End-to-End Sample Record Traces**:
  - `REC-B2-0275` (`trace_id = TRC-FAULT-REC-B2-0275`): Landed in `/Volumes/amit_kundu/bronze/raw_landing/batch_002_fault/partner_media_events.ndjson` -> captured in `amit_kundu.bronze.bronze_partner_events` -> quarantined in `amit_kundu.silver.silver_quarantine_exceptions` (`DOWNSTREAM_DEPENDENCY`, unmapped `TERR_NORDICS_BALTIC_X9`, DS Risk `90.36 CRITICAL`) -> replayed via `ACT-GOV-4F070755` -> promoted to `amit_kundu.gold.gold_media_ops_curated` (`QUARANTINED_THEN_REMEDIATED_TO_GOLD`).
  - `REC-B2-0299` (`trace_id = TRC-FAULT-REC-B2-0299`): Landed in UC Volume -> captured in `amit_kundu.bronze.bronze_partner_events` -> quarantined for negative corrupt royalty reversal (`SOURCE_DATA_DEFECT`, `DQ-CMP-002`) -> intentionally **blocked from replay** during `ACT-GOV-4F070755` (`ISOLATED_IN_QUARANTINE (SOURCE_DATA_DEFECT)`).

---

## 4. Setup & Reproduction Instructions

### A. Offline Local SQLite Mode (Sub-15s Automated Test Suite)
```powershell
# Run full unit & integration test suite (catalog guard, 3-schema routing, hierarchy cycle/orphan, E2E + governance gates)
.\.venv\Scripts\pytest.exe -v

# Run full E2E pipeline locally against SQLite and emit artifacts/e2e_evidence_sqlite.json
.\.venv\Scripts\python.exe -m src.run_e2e_workflow --backend sqlite

# Launch Operational Governance Console locally
.\.venv\Scripts\streamlit.exe run app.py
```

### B. Live Databricks Execution (`amit_kundu.{bronze, silver, gold}`)
```powershell
$env:PATH = "$PWD\.tools\bin;" + $env:PATH
$env:SSL_CERT_FILE = "$PWD\.tools\ca-bundle.pem"
$env:REQUESTS_CA_BUNDLE = "$PWD\.tools\ca-bundle.pem"

# Execute live end-to-end Lakehouse workflow against amit_kundu.{bronze,silver,gold}
.\.venv\Scripts\python.exe -m src.run_e2e_workflow `
  --backend databricks `
  --profile diggibyte-hackathon `
  --warehouse-id 382502c37179ac03
```
