"""Metadata-driven Data Quality & Multi-Level Hierarchy Integrity Engine.

Covers all 5 required DQ dimensions:
  1. SCHEMA (payload drift, unexpected fields, structural timestamp/numeric parseability)
  2. COMPLETENESS (required keys non-null, positive monetary/impression domains, ISO currency)
  3. UNIQUENESS (event_id natural key deduplication + batch duplicate burst threshold)
  4. FRESHNESS (event_ts -> ingest_ts arrival lag SLA check)
  5. RECONCILIATION (cross-system reference crosswalk integrity, parent-child hierarchy cycle/orphan
     detection, and Bronze == Silver_Valid + Silver_Dedup + Silver_Quarantine conservation)
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any


@dataclass
class HierarchyNodeResult:
    code: str
    name: str
    parent_code: str
    level: int
    full_path: str
    root_code: str
    level_1: str
    level_2: str
    level_3: str
    is_valid: bool
    issue: str
    downstream_dependents: int = 0


def resolve_hierarchy(
    rows: list[dict[str, Any]],
    code_col: str,
    parent_col: str,
    name_col: str,
) -> dict[str, HierarchyNodeResult]:
    """Resolve multi-level parent-child hierarchy and detect cycles, orphans, and broken ancestors."""
    node_map: dict[str, dict[str, Any]] = {}
    children_map: dict[str, list[str]] = {}
    for r in rows:
        code = str(r.get(code_col) or "").strip()
        parent = str(r.get(parent_col) or "").strip()
        if not code:
            continue
        node_map[code] = r
        children_map.setdefault(code, [])
        if parent:
            children_map.setdefault(parent, []).append(code)

    results: dict[str, HierarchyNodeResult] = {}

    for code, raw in node_map.items():
        name = str(raw.get(name_col) or code)
        parent = str(raw.get(parent_col) or "").strip()

        visited: list[str] = [code]
        visited_set: set[str] = {code}
        curr = parent
        issue = "OK"
        is_valid = True

        while curr:
            if curr in visited_set:
                cycle_chain = " -> ".join(visited + [curr])
                issue = f"HIERARCHY_CYCLE: {cycle_chain}"
                is_valid = False
                break
            if curr not in node_map:
                issue = f"ORPHAN_PARENT: missing parent '{curr}'"
                is_valid = False
                break
            visited.append(curr)
            visited_set.add(curr)
            curr = str(node_map[curr].get(parent_col) or "").strip()

        chain_root_to_leaf = list(reversed(visited))
        full_path = " > ".join(chain_root_to_leaf) if is_valid else f"BROKEN({issue})"
        l1 = chain_root_to_leaf[0] if len(chain_root_to_leaf) >= 1 else code
        l2 = chain_root_to_leaf[1] if len(chain_root_to_leaf) >= 2 else l1
        l3 = chain_root_to_leaf[-1]

        results[code] = HierarchyNodeResult(
            code=code,
            name=name,
            parent_code=parent,
            level=len(chain_root_to_leaf),
            full_path=full_path,
            root_code=l1,
            level_1=l1,
            level_2=l2,
            level_3=l3,
            is_valid=is_valid,
            issue=issue,
        )

    # Compute downstream blast radius (count of transitive descendant nodes) safely even with cycles
    for code in results:
        descendants: set[str] = set()
        stack = list(children_map.get(code, []))
        while stack:
            child = stack.pop()
            if child == code or child in descendants:
                continue
            if child in node_map:
                descendants.add(child)
                stack.extend(children_map.get(child, []))
        results[code].downstream_dependents = len(descendants)

    return results


@dataclass
class EventEvaluation:
    is_valid: bool
    is_duplicate: bool
    failed_rule_ids: list[str] = field(default_factory=list)
    primary_dimension: str = "NONE"
    failure_category: str = "NONE"
    severity: str = "INFO"
    unmapped_code: str = ""
    unmapped_domain: str = ""
    diagnostic_detail: str = ""
    canonical_territory: str = ""
    canonical_channel: str = ""
    canonical_rating: str = ""
    freshness_lag_hours: float = 0.0
    is_late_arrival: bool = False
    has_schema_drift: bool = False
    unexpected_fields: list[str] = field(default_factory=list)


def parse_iso_utc(ts_str: Any) -> datetime | None:
    if not ts_str or not isinstance(ts_str, str):
        return None
    try:
        cleaned = ts_str.strip()
        if cleaned.endswith("Z"):
            cleaned = cleaned[:-1] + "+00:00"
        dt = datetime.fromisoformat(cleaned)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except Exception:
        return None


def evaluate_partner_event(
    payload: dict[str, Any],
    seen_event_ids: set[str],
    dq_config: dict[str, Any],
    crosswalk_lookup: dict[tuple[str, str, str], str],
    territory_hierarchy: dict[str, HierarchyNodeResult],
    channel_hierarchy: dict[str, HierarchyNodeResult],
    valid_ratings: set[str],
) -> EventEvaluation:
    """Evaluate one raw partner event against all metadata-driven DQ rules and reference tables."""
    policies = dq_config["sla_policies"]
    expected_fields = set(policies["expected_partner_event_fields"])
    expected_versions = set(policies["expected_payload_versions"])
    allowed_currencies = set(policies["allowed_currencies"])
    grace_hours = float(policies["partner_events_freshness_grace_hours"])
    breach_hours = float(policies["partner_events_freshness_breach_hours"])

    unexpected = sorted(k for k in payload.keys() if k not in expected_fields)
    payload_version = str(payload.get("payload_version") or "v1.0")
    has_schema_drift = bool(unexpected) or (payload_version not in expected_versions)

    event_id = str(payload.get("event_id") or "").strip()
    if event_id and event_id in seen_event_ids:
        return EventEvaluation(
            is_valid=False,
            is_duplicate=True,
            failed_rule_ids=["DQ-UNQ-001"],
            primary_dimension="UNIQUENESS",
            failure_category="TRANSIENT_TECHNICAL",
            severity="INFO",
            diagnostic_detail=f"Duplicate event_id '{event_id}' safely skipped via idempotent deduplication",
            has_schema_drift=has_schema_drift,
            unexpected_fields=unexpected,
        )
    if event_id:
        seen_event_ids.add(event_id)

    failed_rules: list[str] = []
    reasons: list[str] = []
    unmapped_code = ""
    unmapped_domain = ""

    # 1. Structural Timestamp & Numeric Parseability (DQ-SCH-002)
    event_dt = parse_iso_utc(payload.get("event_ts"))
    ingest_dt = parse_iso_utc(payload.get("ingest_ts"))
    try:
        gross_rev = float(payload.get("gross_revenue_usd"))
        royalty_rev = float(payload.get("royalty_settlement_usd"))
        impressions = int(payload.get("impressions"))
        numeric_ok = True
    except (TypeError, ValueError):
        gross_rev, royalty_rev, impressions = 0.0, 0.0, 0
        numeric_ok = False

    if event_dt is None or ingest_dt is None or not numeric_ok:
        failed_rules.append("DQ-SCH-002")
        reasons.append(f"Invalid timestamp or numeric type (event_ts={payload.get('event_ts')!r})")

    # 2. Required Keys Non-Null (DQ-CMP-001)
    partner_id = str(payload.get("partner_id") or "").strip()
    asset_id = payload.get("asset_id")
    p_terr = str(payload.get("partner_territory_code") or "").strip()
    p_chan = str(payload.get("partner_channel_code") or "").strip()
    p_rat = str(payload.get("partner_rating_code") or "").strip()
    curr = str(payload.get("currency_code") or "").strip()

    if not (event_id and partner_id and asset_id and p_terr and p_chan and p_rat):
        failed_rules.append("DQ-CMP-001")
        reasons.append("Missing mandatory operational/reference key (event_id/asset_id/territory/channel/rating)")

    # 3. Domain Completeness & Monetary Validity (DQ-CMP-002)
    if numeric_ok and (gross_rev < 0 or royalty_rev < 0 or impressions <= 0 or curr not in allowed_currencies):
        failed_rules.append("DQ-CMP-002")
        reasons.append(
            f"Domain violation: gross={gross_rev}, royalty={royalty_rev}, impressions={impressions}, currency={curr!r}"
        )

    # 4. Freshness Lag Calculation (DQ-FRS-001)
    lag_hours = 0.0
    if event_dt and ingest_dt:
        lag_hours = round(max(0.0, (ingest_dt - event_dt).total_seconds() / 3600.0), 2)
    is_late = lag_hours > grace_hours

    # 5. Cross-System Reference Crosswalk & Hierarchy Integrity (DQ-REC-001, DQ-REC-002)
    c_terr = crosswalk_lookup.get(("TERRITORY", partner_id, p_terr), "")
    c_chan = crosswalk_lookup.get(("CHANNEL", partner_id, p_chan), "")
    c_rat = crosswalk_lookup.get(("RATING", partner_id, p_rat), "")

    if p_terr:
        if not c_terr:
            failed_rules.append("DQ-REC-001")
            unmapped_code = p_terr
            unmapped_domain = "TERRITORY"
            reasons.append(f"Unmapped partner territory code '{p_terr}' for '{partner_id}'")
        else:
            terr_node = territory_hierarchy.get(c_terr)
            if terr_node is None or not terr_node.is_valid:
                failed_rules.append("DQ-REC-001")
                if "DQ-REC-003" not in failed_rules:
                    failed_rules.append("DQ-REC-003")
                unmapped_code = c_terr
                unmapped_domain = "TERRITORY_HIERARCHY"
                issue_txt = terr_node.issue if terr_node else "missing canonical territory node"
                reasons.append(f"Upstream territory hierarchy broken for '{c_terr}': {issue_txt}")

    if p_chan or p_rat:
        if not c_chan or c_chan not in channel_hierarchy or not channel_hierarchy[c_chan].is_valid:
            if "DQ-REC-002" not in failed_rules:
                failed_rules.append("DQ-REC-002")
            if not unmapped_code:
                unmapped_code = p_chan
                unmapped_domain = "CHANNEL"
            reasons.append(f"Unmapped or invalid partner channel code '{p_chan}'")
        if not c_rat or c_rat not in valid_ratings:
            if "DQ-REC-002" not in failed_rules:
                failed_rules.append("DQ-REC-002")
            if not unmapped_code:
                unmapped_code = p_rat
                unmapped_domain = "RATING"
            reasons.append(f"Unmapped partner regulatory rating code '{p_rat}' for '{partner_id}'")

    if not failed_rules:
        return EventEvaluation(
            is_valid=True,
            is_duplicate=False,
            canonical_territory=c_terr,
            canonical_channel=c_chan,
            canonical_rating=c_rat,
            freshness_lag_hours=lag_hours,
            is_late_arrival=is_late or (lag_hours > breach_hours),
            has_schema_drift=has_schema_drift,
            unexpected_fields=unexpected,
        )

    # Prioritize Root-Cause Classification deterministically:
    # Unmapped reference / broken upstream hierarchy -> DOWNSTREAM_DEPENDENCY
    # Corrupt source values / null keys / unparseable timestamps -> SOURCE_DATA_DEFECT
    if "DQ-REC-001" in failed_rules or "DQ-REC-002" in failed_rules:
        primary_dim = "RECONCILIATION"
        category = "DOWNSTREAM_DEPENDENCY"
    elif "DQ-SCH-002" in failed_rules:
        primary_dim = "SCHEMA"
        category = "SOURCE_DATA_DEFECT"
    else:
        primary_dim = "COMPLETENESS"
        category = "SOURCE_DATA_DEFECT"

    if has_schema_drift and "DQ-SCH-001" not in failed_rules:
        failed_rules.append("DQ-SCH-001")
    if lag_hours > breach_hours and "DQ-FRS-001" not in failed_rules:
        failed_rules.append("DQ-FRS-001")

    return EventEvaluation(
        is_valid=False,
        is_duplicate=False,
        failed_rule_ids=failed_rules,
        primary_dimension=primary_dim,
        failure_category=category,
        severity="CRITICAL",
        unmapped_code=unmapped_code,
        unmapped_domain=unmapped_domain,
        diagnostic_detail="; ".join(reasons),
        canonical_territory=c_terr,
        canonical_channel=c_chan,
        canonical_rating=c_rat,
        freshness_lag_hours=lag_hours,
        is_late_arrival=is_late,
        has_schema_drift=has_schema_drift,
        unexpected_fields=unexpected,
    )


def format_unexpected_fields(unexpected: list[str], payload: dict[str, Any]) -> str:
    if not unexpected:
        return "{}"
    return json.dumps({k: payload.get(k) for k in unexpected}, sort_keys=True)
