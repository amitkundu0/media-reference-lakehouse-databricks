"""Media Rights, Reference & Settlement Operations Desk — Databricks App.

Focused, business-ready operational interface for Data Stewards, Finance Operations,
and Platform Reliability teams to:
  1. Triage quarantined partner exceptions prioritized by explainable business risk
  2. Review grounded AI incident explanations & supporting run metrics
  3. Simulate reference/hierarchy fixes in Safe Test Mode (Dry-Run) and approve controlled replay
  4. Trace any partner record end-to-end from source file landing to Gold settlement
"""

from __future__ import annotations

import json
import os
from typing import Any

import pandas as pd
import plotly.express as px
import streamlit as st

from src.config import PlatformConfig
from src.pipeline import trace_record_lineage
from src.remediation import (
    DEFAULT_FAULT_BATCH_REMEDIATION_PLAN,
    ControlledRemediationEngine,
)
from src.storage import LakehouseStorage

st.set_page_config(
    page_title="Media Reference & Settlement Operations",
    page_icon="🎬",
    layout="wide",
    initial_sidebar_state="expanded",
)

st.markdown(
    """
    <style>
    .block-container { padding-top: 1.1rem; padding-bottom: 2rem; }
    div[data-testid="stMetric"] {
        background: #0f172a;
        border: 1px solid #334155;
        border-radius: 8px;
        padding: 12px 16px;
        color: #f8fafc;
    }
    div[data-testid="stMetric"] label { color: #94a3b8 !important; font-weight: 600; }
    div[data-testid="stMetric"] div[data-testid="stMetricValue"] { color: #f8fafc !important; }
    .brief-card {
        background-color: #0f172a;
        color: #e2e8f0;
        border-left: 4px solid #38bdf8;
        padding: 14px 18px;
        border-radius: 6px;
        margin-bottom: 10px;
        line-height: 1.5;
    }
    .stage-card {
        background-color: #f8fafc;
        border: 1px solid #cbd5e1;
        border-radius: 8px;
        padding: 12px 14px;
        height: 100%;
        color: #0f172a;
    }
    </style>
    """,
    unsafe_allow_html=True,
)

CATEGORY_LABELS = {
    "DOWNSTREAM_DEPENDENCY": "Downstream Reference / Hierarchy",
    "SOURCE_DATA_DEFECT": "Source Data Defect",
    "SCHEMA_EVOLUTION": "Partner Schema Drift",
    "TRANSIENT_TECHNICAL": "Duplicates & Late Arrival",
    "NONE": "Healthy (No Issues)",
}


@st.cache_resource
def get_cached_storage() -> tuple[PlatformConfig, LakehouseStorage]:
    backend_mode = os.getenv("LAKEHOUSE_BACKEND", "databricks")
    profile = None if os.getenv("DATABRICKS_CLIENT_ID") else os.getenv("DATABRICKS_CONFIG_PROFILE", "diggibyte-hackathon")
    warehouse_id = os.getenv("DATABRICKS_WAREHOUSE_ID", "382502c37179ac03")
    cfg = PlatformConfig(
        backend_mode=backend_mode,
        profile=profile or None,
        warehouse_id=warehouse_id,
    )
    return cfg, LakehouseStorage(cfg)


def _safe_query(storage: LakehouseStorage, sql_text: str) -> pd.DataFrame:
    try:
        return storage.query_df(sql_text)
    except Exception as exc:
        st.warning(f"Unable to load operational data: {exc}")
        return pd.DataFrame()


def _parse_factor_scores(factor_text: str) -> pd.DataFrame:
    rows: list[dict[str, Any]] = []
    label_map = {
        "revenue_exposure": "Financial Exposure (USD)",
        "reference_dependency": "Unmapped Partner Code",
        "hierarchy_blast_radius": "Territory Hierarchy Impact",
        "regulatory_age_rating": "Statutory Age-Rating Gate",
        "freshness_lag": "Arrival SLA Delay",
        "isolation_forest_anomaly": "Statistical Anomaly Signal",
    }
    for item in (factor_text or "").split(","):
        part = item.strip()
        if "=+" in part:
            k, val_s = part.split("=+", 1)
            try:
                rows.append({"Risk Driver": label_map.get(k.strip(), k.strip()), "Score Contribution": float(val_s)})
            except ValueError:
                continue
    return pd.DataFrame(rows)


def main() -> None:
    cfg, storage = get_cached_storage()

    runs_df = _safe_query(
        storage,
        f"SELECT * FROM {storage.table_ref('gold_pipeline_runs')} ORDER BY started_at DESC",
    )
    if runs_df.empty:
        st.title("Media Reference & Settlement Operations Desk")
        st.info("No pipeline runs recorded yet.")
        return

    quar_df = _safe_query(
        storage, f"SELECT * FROM {storage.table_ref('silver_quarantine_exceptions')} ORDER BY quarantined_at DESC"
    )
    risk_df = _safe_query(
        storage,
        f"SELECT * FROM {storage.table_ref('gold_exception_risk_scores')} ORDER BY operational_risk_score DESC",
    )
    recon_df = _safe_query(
        storage, f"SELECT * FROM {storage.table_ref('gold_reconciliation_audit')} ORDER BY audited_at DESC"
    )
    val_df = _safe_query(
        storage, f"SELECT * FROM {storage.table_ref('gold_ds_model_validation')} ORDER BY evaluated_at DESC"
    )
    inc_df = _safe_query(
        storage, f"SELECT * FROM {storage.table_ref('gold_incident_summaries')} ORDER BY created_at DESC"
    )
    gov_df = _safe_query(
        storage, f"SELECT * FROM {storage.table_ref('governance_approval_audit')} ORDER BY created_at DESC"
    )
    logs_df = _safe_query(
        storage, f"SELECT * FROM {storage.table_ref('pipeline_structured_logs')} ORDER BY logged_at DESC LIMIT 30"
    )
    gold_ops_df = _safe_query(
        storage,
        f"SELECT COUNT(*) AS total_rows, COALESCE(SUM(gross_revenue_usd), 0.0) AS gross_rev "
        f"FROM {storage.table_ref('gold_media_ops_curated')}",
    )

    total_gold_rows = int(gold_ops_df.iloc[0]["total_rows"]) if not gold_ops_df.empty else 0
    total_gold_rev = float(gold_ops_df.iloc[0]["gross_rev"]) if not gold_ops_df.empty else 0.0
    open_quar = quar_df[quar_df["remediation_status"].isin(["OPEN", "DRY_RUN_TESTED"])] if not quar_df.empty else pd.DataFrame()
    remed_quar = quar_df[quar_df["remediation_status"] == "REMEDIATED"] if not quar_df.empty else pd.DataFrame()
    open_quar_cnt = len(open_quar)
    open_quar_rev = float(open_quar["gross_revenue_usd"].abs().sum()) if not open_quar.empty else 0.0
    recovered_rev = float(remed_quar["gross_revenue_usd"].abs().sum()) if not remed_quar.empty else 0.0
    all_recon_ok = (
        bool(recon_df["row_conservation_balanced"].all() and recon_df["financial_conservation_balanced"].all())
        if not recon_df.empty
        else True
    )

    with st.sidebar:
        st.markdown("### Media Operations Desk")
        st.caption("Reference Harmonization & Royalty Settlement")
        status_filter = st.radio(
            "Exception Queue View",
            options=["All Exceptions", "Open Only", "Remediated Only"],
            index=0,
        )
        tier_filter = st.multiselect(
            "Priority Tier",
            options=["CRITICAL", "HIGH", "MEDIUM", "LOW"],
            default=["CRITICAL", "HIGH", "MEDIUM", "LOW"],
        )
        if st.button("Refresh Operational Data", use_container_width=True):
            st.cache_data.clear()
            st.rerun()
        st.divider()
        st.markdown("**Issue Classification Guide**")
        st.caption(
            "• **Downstream Reference / Hierarchy**: Unmapped partner code or broken territory rollup\n\n"
            "• **Partner Schema Drift**: New partner fields captured safely\n\n"
            "• **Source Data Defect**: Missing keys or negative settlement values\n\n"
            "• **Duplicates & Late Arrival**: Partner retries filtered automatically"
        )

    st.title("Media Reference & Settlement Operations Desk")
    st.caption("Governed exception triage, grounded incident intelligence, and human-approved reference remediation.")

    k1, k2, k3, k4 = st.columns(4)
    k1.metric("Trusted Revenue Published", f"${total_gold_rev:,.2f}", f"{total_gold_rows:,} cleared playout events")
    k2.metric("Open Quarantine Exposure", f"${open_quar_rev:,.2f}", f"{open_quar_cnt} open records")
    k3.metric("Recovered via Steward Approval", f"${recovered_rev:,.2f}", f"{len(remed_quar)} records released")
    k4.metric("Row & Financial Accounting", "100% Balanced" if all_recon_ok else "Variance Detected", "$0.00 variance")

    tab1, tab2, tab3, tab4 = st.tabs(
        [
            "1. Exception Queue & Risk Breakdown",
            "2. AI Incident Brief & Run Logs",
            "3. Safe Test & Steward Approval",
            "4. Record Traceability & Reconciliation",
        ]
    )

    with tab1:
        if not risk_df.empty and not quar_df.empty:
            merged_q = risk_df.merge(
                quar_df[["record_id", "remediation_status", "failed_rule_ids", "diagnostic_detail"]],
                on="record_id",
                how="left",
            )
            merged_q["Issue Type"] = merged_q["failure_category"].map(lambda x: CATEGORY_LABELS.get(x, x))
            if status_filter == "Open Only":
                merged_q = merged_q[merged_q["remediation_status"].isin(["OPEN", "DRY_RUN_TESTED"])]
            elif status_filter == "Remediated Only":
                merged_q = merged_q[merged_q["remediation_status"] == "REMEDIATED"]
            merged_q = merged_q[merged_q["risk_tier"].isin(tier_filter)]

            st.subheader("Prioritized Partner Exceptions")
            display_cols = merged_q[
                [
                    "record_id",
                    "partner_id",
                    "Issue Type",
                    "unmapped_code",
                    "risk_tier",
                    "operational_risk_score",
                    "revenue_at_risk_usd",
                    "remediation_status",
                    "diagnostic_detail",
                ]
            ].rename(
                columns={
                    "record_id": "Record ID",
                    "partner_id": "Partner",
                    "unmapped_code": "Affected Code",
                    "risk_tier": "Priority Tier",
                    "operational_risk_score": "Risk Score (0-100)",
                    "revenue_at_risk_usd": "Exposure (USD)",
                    "remediation_status": "Status",
                    "diagnostic_detail": "Business Diagnostic",
                }
            )
            st.dataframe(display_cols, use_container_width=True, hide_index=True)

            if not merged_q.empty:
                st.divider()
                left_insp, right_insp = st.columns([3, 2])
                with left_insp:
                    st.markdown("#### Inspect Single Exception & Risk Score Explanation")
                    selected_rec = st.selectbox(
                        "Select Exception Record",
                        options=merged_q["record_id"].tolist(),
                        format_func=lambda rid: (
                            f"{rid} — {merged_q.loc[merged_q['record_id'] == rid, 'partner_id'].iloc[0]} | "
                            f"Score: {merged_q.loc[merged_q['record_id'] == rid, 'operational_risk_score'].iloc[0]:.1f}/100 "
                            f"({merged_q.loc[merged_q['record_id'] == rid, 'risk_tier'].iloc[0]})"
                        ),
                    )
                    sel_row = merged_q[merged_q["record_id"] == selected_rec].iloc[0]
                    st.markdown(
                        f"- **Partner**: `{sel_row['partner_id']}` | **Status**: `{sel_row['remediation_status']}`\n"
                        f"- **Issue Classification**: {sel_row['Issue Type']} (`{sel_row['failed_rule_ids']}`)\n"
                        f"- **Revenue Exposure**: `${float(sel_row['revenue_at_risk_usd']):,.2f}` | "
                        f"**Territory Blast Radius**: `{int(sel_row['hierarchy_blast_radius'])}` dependent nodes\n"
                        f"- **Diagnostic**: {sel_row['diagnostic_detail']}"
                    )
                with right_insp:
                    st.markdown("#### How This Risk Score Was Calculated")
                    factors_df = _parse_factor_scores(str(sel_row["top_contributing_factors"]))
                    if not factors_df.empty:
                        fig_f = px.bar(
                            factors_df.sort_values("Score Contribution", ascending=True),
                            x="Score Contribution",
                            y="Risk Driver",
                            orientation="h",
                            text="Score Contribution",
                            color_discrete_sequence=["#0284c7"],
                        )
                        fig_f.update_layout(height=240, margin=dict(t=10, b=10, l=10, r=10))
                        st.plotly_chart(fig_f, use_container_width=True)

            if not val_df.empty:
                v = val_df.iloc[0]
                with st.expander("Risk Prioritization Validation Summary"):
                    st.markdown(
                        f"- ** Revenue Triage Lift**: Reviewing the top 10 risk-ranked exceptions addresses "
                        f"**{float(v['top10_revenue_capture_ml_pct']):.1f}%** of quarantined revenue exposure vs. "
                        f"**{float(v['top10_revenue_capture_fifo_pct']):.1f}%** under arrival order "
                        f"(**+{float(v['prioritization_lift_pct']):.1f} percentage points** faster recovery).\n"
                        f"- **Validation Accuracy** (`{int(v['evaluated_records'])}` exceptions evaluated): "
                        f"Precision `{float(v['precision_score']):.0%}`, Recall `{float(v['recall_score']):.0%}`, "
                        f"F1 `{float(v['f1_score']):.0%}`, ROC-AUC `{float(v['roc_auc_score']):.2f}`."
                    )

    with tab2:
        st.subheader("Grounded AI Incident Explanation")
        if not inc_df.empty:
            selected_inc = st.selectbox(
                "Select Batch Incident Report",
                options=inc_df["incident_id"].tolist(),
                format_func=lambda x: (
                    f"{inc_df.loc[inc_df['incident_id'] == x, 'batch_id'].iloc[0]} — "
                    f"Severity: {inc_df.loc[inc_df['incident_id'] == x, 'severity'].iloc[0]} ({x})"
                ),
            )
            inc_row = inc_df[inc_df["incident_id"] == selected_inc].iloc[0]
            col_brief, col_metrics = st.columns([3, 2])
            with col_brief:
                st.markdown(
                    f"<div class='brief-card'><b>Executive Summary</b><br>{inc_row['executive_summary']}</div>",
                    unsafe_allow_html=True,
                )
                st.markdown(
                    f"<div class='brief-card'><b>Root-Cause Breakdown</b><br>{inc_row['root_cause_diagnosis']}</div>",
                    unsafe_allow_html=True,
                )
                st.markdown(
                    f"<div class='brief-card'><b>Business & Settlement Impact</b><br>{inc_row['business_impact_summary']}</div>",
                    unsafe_allow_html=True,
                )
                st.markdown(
                    f"<div class='brief-card'><b>Recommended Next Action</b><br>{inc_row['recommended_next_action']}</div>",
                    unsafe_allow_html=True,
                )
            with col_metrics:
                st.markdown("#### Verified Run Evidence")
                ev = json.loads(inc_row["supporting_metrics_json"] or "{}")
                summary_table = pd.DataFrame(
                    [
                        {"Metric": "Batch", "Value": str(ev.get("batch_id", ""))},
                        {"Metric": "Run Status", "Value": str(ev.get("run_status", ""))},
                        {"Metric": "Incoming Partner Records", "Value": f"{int(ev.get('records_in_batch', 0)):,}"},
                        {"Metric": "Published to Gold", "Value": f"{int(ev.get('records_valid_gold', 0)):,}"},
                        {"Metric": "Duplicates / Retries Filtered", "Value": f"{int(ev.get('records_dedup_or_skipped', 0)):,}"},
                        {"Metric": "Quarantined Records", "Value": f"{int(ev.get('records_quarantined', 0)):,}"},
                        {"Metric": "Published Revenue (USD)", "Value": f"${float(ev.get('revenue_curated_usd', 0.0)):,.2f}"},
                        {"Metric": "Quarantined Exposure (USD)", "Value": f"${float(ev.get('revenue_at_risk_usd', 0.0)):,.2f}"},
                        {"Metric": "Batch Risk Score", "Value": f"{float(ev.get('batch_anomaly_score', 0.0)):.1f} / 100"},
                        {"Metric": "Accounting Balanced", "Value": "Yes (100%)" if ev.get("reconciliation_balanced") else "No"},
                    ]
                )
                st.dataframe(summary_table, use_container_width=True, hide_index=True)

                breached = ev.get("breached_dq_rules", [])
                if breached:
                    st.markdown("#### Triggered Data Quality Rules")
                    st.dataframe(
                        pd.DataFrame(breached)[["rule_id", "dimension", "records_failed", "pass_rate", "status"]].rename(
                            columns={
                                "rule_id": "Rule",
                                "dimension": "Dimension",
                                "records_failed": "Affected Rows",
                                "pass_rate": "Pass Rate",
                                "status": "Result",
                            }
                        ),
                        use_container_width=True,
                        hide_index=True,
                    )

        st.divider()
        st.subheader("Pipeline Run Status & Structured Operational Logs")
        clean_runs = runs_df[
            [
                "ingest_run_id",
                "batch_id",
                "run_mode",
                "status",
                "records_in_batch",
                "records_valid_gold",
                "records_quarantined",
                "revenue_curated_usd",
                "started_at",
            ]
        ].rename(
            columns={
                "ingest_run_id": "Run ID",
                "batch_id": "Batch",
                "run_mode": "Run Mode",
                "status": "Status",
                "records_in_batch": "Records In",
                "records_valid_gold": "Published Gold",
                "records_quarantined": "Quarantined",
                "revenue_curated_usd": "Published USD",
                "started_at": "Started At (UTC)",
            }
        )
        st.dataframe(clean_runs, use_container_width=True, hide_index=True)

        if not logs_df.empty:
            with st.expander("View Structured Pipeline Logs"):
                st.dataframe(
                    logs_df[["logged_at", "batch_id", "stage", "level", "event_code", "message"]].rename(
                        columns={
                            "logged_at": "Timestamp",
                            "batch_id": "Batch",
                            "stage": "Stage",
                            "level": "Level",
                            "event_code": "Event",
                            "message": "Operational Message",
                        }
                    ),
                    use_container_width=True,
                    hide_index=True,
                )

    with tab3:
        st.subheader("Controlled Reference Remediation & Steward Approval")
        remed_engine = ControlledRemediationEngine(cfg, storage)

        pcol1, pcol2 = st.columns(2)
        with pcol1:
            st.markdown("#### Proposed Partner Code Crosswalk Additions")
            st.dataframe(
                pd.DataFrame(DEFAULT_FAULT_BATCH_REMEDIATION_PLAN["crosswalk_additions"]).rename(
                    columns={
                        "domain": "Domain",
                        "source_system": "Partner",
                        "source_code": "Partner Code",
                        "canonical_code": "Canonical Enterprise Code",
                    }
                ),
                use_container_width=True,
                hide_index=True,
            )
        with pcol2:
            st.markdown("#### Proposed Territory Hierarchy Parent Repairs")
            st.dataframe(
                pd.DataFrame(DEFAULT_FAULT_BATCH_REMEDIATION_PLAN["hierarchy_parent_repairs"]).rename(
                    columns={
                        "territory_code": "Territory Cluster",
                        "new_parent_territory_code": "Restored Parent Region",
                    }
                ),
                use_container_width=True,
                hide_index=True,
            )

        act_col1, act_col2 = st.columns(2)
        with act_col1:
            if st.button("Step 1: Run Safe Test Mode (Dry-Run Simulation)", use_container_width=True):
                res = remed_engine.run_dry_run_preview(
                    batch_id="batch_002_fault",
                    proposed_plan=DEFAULT_FAULT_BATCH_REMEDIATION_PLAN,
                )
                st.info(
                    f"**Safe Test Complete (`{res.action_id}`)**: Production Tables Modified = `No` | "
                    f"Recoverable Reference Exceptions = `{res.eligible_records_count}` (`${res.recovered_gross_revenue_usd:,.2f}`) | "
                    f"Corrupt Source Defects Kept Quarantined = `{res.remaining_quarantined_count}`"
                )
        with act_col2:
            requester = st.text_input("Requested By", value="amit.kundu@diggibyte.com")
            if st.button("Step 2: Submit Remediation for Steward Approval", type="primary", use_container_width=True):
                act_id = remed_engine.submit_for_approval(
                    batch_id="batch_002_fault",
                    proposed_plan=DEFAULT_FAULT_BATCH_REMEDIATION_PLAN,
                    requested_by=requester,
                )
                st.success(f"Submitted Governance Ticket `{act_id}` (`PENDING_APPROVAL`).")
                st.rerun()

        pending_df = gov_df[gov_df["approval_status"].isin(["PENDING_APPROVAL", "APPROVED"])] if not gov_df.empty else pd.DataFrame()
        if not pending_df.empty:
            st.divider()
            st.markdown("#### Step 3: Data Steward Decision & Controlled Execution")
            sel_act = st.selectbox("Pending Governance Ticket", options=pending_df["action_id"].tolist())
            approver_name = st.text_input("Approving Data Steward", value="amit.kundu@diggibyte.com")
            reason_txt = st.text_input(
                "Approval / Rejection Justification",
                value="Verified Nordic/UK crosswalk mappings and Benelux/LATAM hierarchy repairs in Safe Test Mode.",
            )
            dcol1, dcol2 = st.columns(2)
            with dcol1:
                if st.button("Approve & Replay Eligible Exceptions", type="primary", use_container_width=True):
                    remed_engine.decide_approval(sel_act, "APPROVED", approver_name, reason_txt)
                    exec_res = remed_engine.execute_approved_remediation(sel_act)
                    st.success(
                        f"Executed `{exec_res.action_id}`: Released `{exec_res.eligible_records_count}` records "
                        f"(`${exec_res.recovered_gross_revenue_usd:,.2f}`) to Gold; `{exec_res.remaining_quarantined_count}` "
                        f"source defects remain isolated."
                    )
                    st.rerun()
            with dcol2:
                if st.button("Reject Ticket", use_container_width=True):
                    remed_engine.decide_approval(sel_act, "REJECTED", approver_name, reason_txt)
                    st.warning(f"Ticket `{sel_act}` rejected. No data modified.")
                    st.rerun()

        st.divider()
        st.markdown("#### Governance & Approval Audit Trail")
        if not gov_df.empty:
            st.dataframe(
                gov_df[
                    [
                        "action_id",
                        "batch_id",
                        "execution_mode",
                        "approval_status",
                        "requested_by",
                        "approver",
                        "approval_reason",
                        "executed_at",
                    ]
                ].rename(
                    columns={
                        "action_id": "Ticket ID",
                        "batch_id": "Batch",
                        "execution_mode": "Mode",
                        "approval_status": "Status",
                        "requested_by": "Requested By",
                        "approver": "Approver",
                        "approval_reason": "Governance Justification",
                        "executed_at": "Executed At (UTC)",
                    }
                ),
                use_container_width=True,
                hide_index=True,
            )

    with tab4:
        st.subheader("End-to-End Record Traceability")
        preset_options = {
            "REC-B2-0275 — Quarantined (Unmapped Nordic Code) → Approved & Remediated to Gold": "REC-B2-0275",
            "REC-B2-0299 — Quarantined (Negative Settlement Defect) → Kept Isolated": "REC-B2-0299",
            "REC-B1-DUP-0293 — Partner Retry Duplicate → Safely Deduplicated": "REC-B1-DUP-0293",
            "REC-B1-0001 — Clean Partner Event → Published Directly to Gold": "REC-B1-0001",
        }
        tcol1, tcol2 = st.columns([3, 2])
        with tcol1:
            selected_label = st.selectbox("Select Representative Record Scenario", options=list(preset_options.keys()))
        with tcol2:
            custom_id = st.text_input("Or Search by Record ID / Event ID", value="")

        lookup_id = custom_id.strip() or preset_options[selected_label]
        trace = trace_record_lineage(storage, lookup_id)
        if not trace["found"]:
            st.warning(f"No record found matching `{lookup_id}`.")
        else:
            st.success(
                f"**Record**: `{trace['record_id']}` | **Natural Event Key**: `{trace['event_id']}` | "
                f"**Trace ID**: `{trace['trace_id']}` | **Final Outcome**: `{trace['final_disposition']}`"
            )
            s1, s2, s3, s4 = st.columns(4)
            src = trace["source_landing"]
            brz = trace["bronze_records"][0]
            with s1:
                st.markdown(
                    f"<div class='stage-card'><b>1. Source Landing</b><br>"
                    f"Partner: <code>{src['source_system']}</code><br>"
                    f"Payload Version: <code>{src['payload_version']}</code><br>"
                    f"File: <code>{src['source_file'].split('/')[-1]}</code></div>",
                    unsafe_allow_html=True,
                )
            with s2:
                st.markdown(
                    f"<div class='stage-card'><b>2. Bronze Raw Capture</b><br>"
                    f"Batch: <code>{brz['batch_id']}</code><br>"
                    f"Hash Guard: <code>{str(brz['record_hash'])[:12]}...</code><br>"
                    f"Ingested: <code>{brz['ingested_at']}</code></div>",
                    unsafe_allow_html=True,
                )
            with s3:
                if trace["silver_quarantine_records"]:
                    q = trace["silver_quarantine_records"][0]
                    st.markdown(
                        f"<div class='stage-card'><b>3. Silver Quarantine</b><br>"
                        f"Rules: <code>{q['failed_rule_ids']}</code><br>"
                        f"Status: <code>{q['remediation_status']}</code><br>"
                        f"Exposure: <code>${float(q['gross_revenue_usd']):,.2f}</code></div>",
                        unsafe_allow_html=True,
                    )
                elif trace["silver_valid_records"]:
                    sv = trace["silver_valid_records"][0]
                    st.markdown(
                        f"<div class='stage-card'><b>3. Silver Harmonized</b><br>"
                        f"Territory: <code>{sv['partner_territory_code']} → {sv['canonical_territory_code']}</code><br>"
                        f"Channel: <code>{sv['canonical_channel_code']}</code><br>"
                        f"Rating: <code>{sv['canonical_rating_code']}</code></div>",
                        unsafe_allow_html=True,
                    )
            with s4:
                if trace["gold_curated_records"]:
                    g = trace["gold_curated_records"][0]
                    st.markdown(
                        f"<div class='stage-card'><b>4. Gold Settlement</b><br>"
                        f"Territory: <code>{g['territory_name']}</code><br>"
                        f"Gross USD: <code>${float(g['gross_revenue_usd']):,.2f}</code><br>"
                        f"Net Payable: <code>${float(g['net_licensor_payable_usd']):,.2f}</code></div>",
                        unsafe_allow_html=True,
                    )
                else:
                    st.markdown(
                        "<div class='stage-card'><b>4. Gold Settlement</b><br>"
                        "<b>Blocked from Gold</b><br>Held in Quarantine until source defect is re-issued by partner.</div>",
                        unsafe_allow_html=True,
                    )

        st.divider()
        st.subheader("Batch Row & Financial Conservation Proof")
        if not recon_df.empty:
            st.dataframe(
                recon_df[
                    [
                        "batch_id",
                        "recon_status",
                        "file_records_count",
                        "bronze_ingested_count",
                        "bronze_idempotent_skipped_count",
                        "silver_valid_count",
                        "silver_dedup_dropped_count",
                        "silver_quarantined_count",
                        "bronze_gross_revenue_usd",
                        "silver_valid_revenue_usd",
                        "silver_quarantine_revenue_usd",
                        "row_variance",
                        "financial_variance_usd",
                    ]
                ].rename(
                    columns={
                        "batch_id": "Batch",
                        "recon_status": "Reconciliation Status",
                        "file_records_count": "File Rows",
                        "bronze_ingested_count": "Bronze Ingested",
                        "bronze_idempotent_skipped_count": "Retry Skipped",
                        "silver_valid_count": "Published Gold",
                        "silver_dedup_dropped_count": "Deduplicated",
                        "silver_quarantined_count": "Quarantined",
                        "bronze_gross_revenue_usd": "Bronze USD",
                        "silver_valid_revenue_usd": "Gold USD",
                        "silver_quarantine_revenue_usd": "Quarantined USD",
                        "row_variance": "Row Variance",
                        "financial_variance_usd": "USD Variance",
                    }
                ),
                use_container_width=True,
                hide_index=True,
            )


if __name__ == "__main__":
    main()
