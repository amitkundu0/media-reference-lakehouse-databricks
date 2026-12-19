"""Deterministic synthetic dataset generator for Media Reference & Operational Harmonization.

Generates strictly synthetic ERP/CRM master reference CSV extracts and NDJSON partner playout/royalty
event streams for:
  - batch_001_happy: clean baseline + retry duplicates + minor late arrivals
  - batch_002_fault: controlled fault injection (schema evolution, unmapped reference codes,
    broken territory hierarchy cycle & orphan, duplicate burst, malformed records, 72h delayed drop)
"""

from __future__ import annotations

import csv
import json
import random
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from src.config import DEFAULT_SAMPLE_BATCHES_DIR

SYNTHETIC_ASSETS = [
    ("AST-1001", "Northern Horizon S1", "DRAMA", True),
    ("AST-1002", "Velocity Grand Prix Live", "SPORTS", False),
    ("AST-1003", "Midnight Cipher", "THRILLER", True),
    ("AST-1004", "Planet Oceanus UHD", "DOCUMENTARY", False),
    ("AST-1005", "Starlight Academy", "KIDS_FAMILY", True),
    ("AST-1006", "Echoes of Berlin", "DRAMA", True),
    ("AST-1007", "Cyber Arena Finals", "ESPORTS", False),
    ("AST-1008", "Chef's Table Kyoto", "LIFESTYLE", False),
    ("AST-1009", "Shadow Protocol", "ACTION", True),
    ("AST-1010", "Tiny Explorers Club", "KIDS_FAMILY", True),
]

BASE_TERRITORIES = [
    ("GLOBAL", "Global Media Rights Root", "", "GLOBAL", "GLOBAL", 0.00, True, "2025-01-01"),
    ("NAM", "North America", "GLOBAL", "NAM", "NAM", 0.00, True, "2025-01-01"),
    ("EMEA", "Europe Middle East Africa", "GLOBAL", "EMEA", "EMEA", 0.00, True, "2025-01-01"),
    ("APAC", "Asia Pacific", "GLOBAL", "APAC", "APAC", 0.00, True, "2025-01-01"),
    ("LATAM", "Latin America", "GLOBAL", "LATAM", "LATAM", 0.00, True, "2025-01-01"),
    ("NAM_USCA", "US & Canada Cluster", "NAM", "NAM-NORTH", "NAM", 0.00, True, "2025-01-01"),
    ("EMEA_WEST", "Western Europe Cluster", "EMEA", "EU-WEST", "EMEA", 0.05, True, "2025-01-01"),
    ("EMEA_BENELUX", "Benelux Rights Cluster", "EMEA", "EU-BNL", "EMEA", 0.05, True, "2025-01-01"),
    ("EMEA_NORDICS", "Nordic & Baltic Cluster", "EMEA", "EU-NORDIC", "EMEA", 0.04, True, "2025-01-01"),
    ("APAC_EAST", "East Asia & Oceania", "APAC", "APAC-EAST", "APAC", 0.08, True, "2025-01-01"),
    ("LATAM_SOUTH", "Southern Cone & Brazil", "LATAM", "LATAM-SOUTH", "LATAM", 0.10, True, "2025-01-01"),
    ("US", "United States", "NAM_USCA", "ISO-US", "NAM", 0.00, True, "2025-01-01"),
    ("CA", "Canada", "NAM_USCA", "ISO-CA", "NAM", 0.05, True, "2025-01-01"),
    ("GB", "United Kingdom & Ireland", "EMEA_WEST", "ISO-GB", "EMEA", 0.05, True, "2025-01-01"),
    ("DE", "Germany Austria Switzerland", "EMEA_WEST", "ISO-DE", "EMEA", 0.06, True, "2025-01-01"),
    ("FR", "France & Monaco", "EMEA_WEST", "ISO-FR", "EMEA", 0.06, True, "2025-01-01"),
    ("BENELUX", "Belgium Netherlands Luxembourg", "EMEA_BENELUX", "ISO-BNL", "EMEA", 0.05, True, "2025-01-01"),
    ("SE_NO_FI", "Sweden Norway Finland", "EMEA_NORDICS", "ISO-NORD", "EMEA", 0.04, True, "2025-01-01"),
    ("JP", "Japan", "APAC_EAST", "ISO-JP", "APAC", 0.10, True, "2025-01-01"),
    ("AU", "Australia & New Zealand", "APAC_EAST", "ISO-AU", "APAC", 0.05, True, "2025-01-01"),
    ("BR", "Brazil", "LATAM_SOUTH", "ISO-BR", "LATAM", 0.12, True, "2025-01-01"),
]

BASE_CHANNELS = [
    ("ALL_DIST", "All Distribution Platforms", "", "ROOT", "HYBRID", True, "2025-01-01"),
    ("OTT_STREAMING", "Over-The-Top Streaming", "ALL_DIST", "DIGITAL_OTT", "HYBRID", True, "2025-01-01"),
    ("LINEAR_TV", "Linear Broadcast & Cable", "ALL_DIST", "BROADCAST", "AD_AFFILIATE", True, "2025-01-01"),
    ("SYNDICATION_B2B", "International Partner Syndication", "ALL_DIST", "LICENSING", "FIXED_ROYALTY", True, "2025-01-01"),
    ("SVOD_PREMIUM", "Subscription VOD Premium", "OTT_STREAMING", "DIGITAL_OTT", "SUBSCRIPTION", True, "2025-01-01"),
    ("AVOD_FAST", "Ad-Supported VOD & FAST", "OTT_STREAMING", "DIGITAL_OTT", "ADVERTISING", True, "2025-01-01"),
    ("TVOD_RENTAL", "Transactional VOD", "OTT_STREAMING", "DIGITAL_OTT", "TRANSACTIONAL", True, "2025-01-01"),
    ("CABLE_PAY", "Pay Cable Network", "LINEAR_TV", "BROADCAST", "AFFILIATE_FEE", True, "2025-01-01"),
    ("FTA_BROADCAST", "Free-To-Air Terrestrial", "LINEAR_TV", "BROADCAST", "ADVERTISING", True, "2025-01-01"),
    ("INTL_LICENSING", "Regional Licensor Output", "SYNDICATION_B2B", "LICENSING", "ROYALTY_SHARE", True, "2025-01-01"),
]

BASE_RATINGS = [
    ("G", "General All Ages", 0, "GLOBAL_STANDARDS", False),
    ("PG", "Parental Guidance Suggested", 8, "GLOBAL_STANDARDS", False),
    ("PG-13", "Teen 13+ Content Advisory", 13, "MPAA_OFCOM_HARMONIZED", True),
    ("TV-14", "Mature Teen 14+Watershed", 14, "FCC_OFCOM_FSK", True),
    ("R-18", "Restricted Adult 18+ PIN Required", 18, "STATUTORY_AGE_GATE", True),
]

BASE_CROSSWALK = [
    # STREAMFLIX_EU mappings
    ("CW-001", "TERRITORY", "STREAMFLIX_EU", "SF_UK_IE", "GB", "ACTIVE", "2025-01-01", "SYSTEM_SEED"),
    ("CW-002", "TERRITORY", "STREAMFLIX_EU", "SF_DACH", "DE", "ACTIVE", "2025-01-01", "SYSTEM_SEED"),
    ("CW-003", "TERRITORY", "STREAMFLIX_EU", "SF_FRANCE", "FR", "ACTIVE", "2025-01-01", "SYSTEM_SEED"),
    ("CW-004", "TERRITORY", "STREAMFLIX_EU", "SF_BENELUX", "BENELUX", "ACTIVE", "2025-01-01", "SYSTEM_SEED"),
    ("CW-005", "TERRITORY", "STREAMFLIX_EU", "SF_NORDICS", "SE_NO_FI", "ACTIVE", "2025-01-01", "SYSTEM_SEED"),
    ("CW-006", "CHANNEL", "STREAMFLIX_EU", "SF_SVOD", "SVOD_PREMIUM", "ACTIVE", "2025-01-01", "SYSTEM_SEED"),
    ("CW-007", "CHANNEL", "STREAMFLIX_EU", "SF_FAST_AD", "AVOD_FAST", "ACTIVE", "2025-01-01", "SYSTEM_SEED"),
    ("CW-008", "RATING", "STREAMFLIX_EU", "PEGI_ALL", "G", "ACTIVE", "2025-01-01", "SYSTEM_SEED"),
    ("CW-009", "RATING", "STREAMFLIX_EU", "PEGI_7", "PG", "ACTIVE", "2025-01-01", "SYSTEM_SEED"),
    ("CW-010", "RATING", "STREAMFLIX_EU", "PEGI_12", "PG-13", "ACTIVE", "2025-01-01", "SYSTEM_SEED"),
    ("CW-011", "RATING", "STREAMFLIX_EU", "BBFC_15", "TV-14", "ACTIVE", "2025-01-01", "SYSTEM_SEED"),
    ("CW-012", "RATING", "STREAMFLIX_EU", "PEGI_18", "R-18", "ACTIVE", "2025-01-01", "SYSTEM_SEED"),
    # ADPULSE_NA mappings
    ("CW-013", "TERRITORY", "ADPULSE_NA", "NA_USA", "US", "ACTIVE", "2025-01-01", "SYSTEM_SEED"),
    ("CW-014", "TERRITORY", "ADPULSE_NA", "NA_CAN", "CA", "ACTIVE", "2025-01-01", "SYSTEM_SEED"),
    ("CW-015", "TERRITORY", "ADPULSE_NA", "LATAM_BRAZIL", "BR", "ACTIVE", "2025-01-01", "SYSTEM_SEED"),
    ("CW-016", "CHANNEL", "ADPULSE_NA", "AP_FAST", "AVOD_FAST", "ACTIVE", "2025-01-01", "SYSTEM_SEED"),
    ("CW-017", "CHANNEL", "ADPULSE_NA", "AP_CABLE", "CABLE_PAY", "ACTIVE", "2025-01-01", "SYSTEM_SEED"),
    ("CW-018", "CHANNEL", "ADPULSE_NA", "AP_TVOD", "TVOD_RENTAL", "ACTIVE", "2025-01-01", "SYSTEM_SEED"),
    ("CW-019", "RATING", "ADPULSE_NA", "TV-G", "G", "ACTIVE", "2025-01-01", "SYSTEM_SEED"),
    ("CW-020", "RATING", "ADPULSE_NA", "TV-PG", "PG", "ACTIVE", "2025-01-01", "SYSTEM_SEED"),
    ("CW-021", "RATING", "ADPULSE_NA", "PG13_US", "PG-13", "ACTIVE", "2025-01-01", "SYSTEM_SEED"),
    ("CW-022", "RATING", "ADPULSE_NA", "TV14_US", "TV-14", "ACTIVE", "2025-01-01", "SYSTEM_SEED"),
    ("CW-023", "RATING", "ADPULSE_NA", "TVMA_US", "R-18", "ACTIVE", "2025-01-01", "SYSTEM_SEED"),
    # SYNDICATE_APAC mappings
    ("CW-024", "TERRITORY", "SYNDICATE_APAC", "APAC_JPN", "JP", "ACTIVE", "2025-01-01", "SYSTEM_SEED"),
    ("CW-025", "TERRITORY", "SYNDICATE_APAC", "APAC_ANZ", "AU", "ACTIVE", "2025-01-01", "SYSTEM_SEED"),
    ("CW-026", "CHANNEL", "SYNDICATE_APAC", "SYN_INTL", "INTL_LICENSING", "ACTIVE", "2025-01-01", "SYSTEM_SEED"),
    ("CW-027", "CHANNEL", "SYNDICATE_APAC", "SYN_FTA", "FTA_BROADCAST", "ACTIVE", "2025-01-01", "SYSTEM_SEED"),
    ("CW-028", "RATING", "SYNDICATE_APAC", "EIRIN_G", "G", "ACTIVE", "2025-01-01", "SYSTEM_SEED"),
    ("CW-029", "RATING", "SYNDICATE_APAC", "EIRIN_PG12", "PG-13", "ACTIVE", "2025-01-01", "SYSTEM_SEED"),
    ("CW-030", "RATING", "SYNDICATE_APAC", "ACB_M15", "TV-14", "ACTIVE", "2025-01-01", "SYSTEM_SEED"),
    ("CW-031", "RATING", "SYNDICATE_APAC", "EIRIN_R18", "R-18", "ACTIVE", "2025-01-01", "SYSTEM_SEED"),
]

PARTNER_PROFILES = {
    "STREAMFLIX_EU": {
        "territories": ["SF_UK_IE", "SF_DACH", "SF_FRANCE", "SF_BENELUX", "SF_NORDICS"],
        "channels": ["SF_SVOD", "SF_FAST_AD"],
        "ratings": ["PEGI_ALL", "PEGI_7", "PEGI_12", "BBFC_15", "PEGI_18"],
        "currencies": ["EUR", "GBP", "SEK"],
    },
    "ADPULSE_NA": {
        "territories": ["NA_USA", "NA_CAN", "LATAM_BRAZIL"],
        "channels": ["AP_FAST", "AP_CABLE", "AP_TVOD"],
        "ratings": ["TV-G", "TV-PG", "PG13_US", "TV14_US", "TVMA_US"],
        "currencies": ["USD"],
    },
    "SYNDICATE_APAC": {
        "territories": ["APAC_JPN", "APAC_ANZ"],
        "channels": ["SYN_INTL", "SYN_FTA"],
        "ratings": ["EIRIN_G", "EIRIN_PG12", "ACB_M15", "EIRIN_R18"],
        "currencies": ["JPY", "AUD", "USD"],
    },
}


@dataclass
class GeneratedBatchManifest:
    batch_id: str
    batch_dir: Path
    files: dict[str, Path]
    event_count: int
    expected_fault_summary: dict[str, int]


def _write_csv(path: Path, headers: list[str], rows: list[tuple[Any, ...]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(headers)
        for row in rows:
            writer.writerow(row)


def _iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _make_clean_event(
    rng: random.Random,
    seq: int,
    batch_prefix: str,
    base_ingest_dt: datetime,
    partner_override: str | None = None,
    lag_hours_range: tuple[float, float] = (0.5, 6.0),
    payload_version: str = "v1.1",
) -> dict[str, Any]:
    partner_id = partner_override or rng.choice(list(PARTNER_PROFILES.keys()))
    prof = PARTNER_PROFILES[partner_id]
    asset_id, title, genre, _ = rng.choice(SYNTHETIC_ASSETS)
    impressions = rng.randint(2_500, 185_000)
    gross_rev = round(impressions * rng.uniform(0.018, 0.065), 2)
    royalty = round(gross_rev * rng.uniform(0.22, 0.42), 2)
    lag_h = rng.uniform(*lag_hours_range)
    event_dt = base_ingest_dt - timedelta(hours=lag_h)
    return {
        "record_id": f"REC-{batch_prefix}-{seq:04d}",
        "event_id": f"EVT-{batch_prefix}-{seq:04d}",
        "partner_id": partner_id,
        "payload_version": payload_version,
        "asset_id": asset_id,
        "content_title": title,
        "genre_code": genre,
        "partner_territory_code": rng.choice(prof["territories"]),
        "partner_channel_code": rng.choice(prof["channels"]),
        "partner_rating_code": rng.choice(prof["ratings"]),
        "currency_code": rng.choice(prof["currencies"]),
        "impressions": impressions,
        "gross_revenue_usd": gross_rev,
        "royalty_settlement_usd": royalty,
        "event_ts": _iso(event_dt),
        "ingest_ts": _iso(base_ingest_dt),
    }


def generate_happy_batch(output_root: Path = DEFAULT_SAMPLE_BATCHES_DIR) -> GeneratedBatchManifest:
    """Generate batch_001_happy: clean reference tables + 300 NDJSON events (8 retry dups, 6 minor late)."""
    batch_id = "batch_001_happy"
    batch_dir = output_root / batch_id
    batch_dir.mkdir(parents=True, exist_ok=True)
    rng = random.Random(2026121901)

    terr_path = batch_dir / "erp_territories_hierarchy.csv"
    _write_csv(
        terr_path,
        [
            "territory_code",
            "territory_name",
            "parent_territory_code",
            "iso_region",
            "global_macro_region",
            "royalty_withholding_rate",
            "is_active",
            "effective_from",
        ],
        BASE_TERRITORIES,
    )

    chan_path = batch_dir / "erp_channel_hierarchy.csv"
    _write_csv(
        chan_path,
        [
            "channel_code",
            "channel_name",
            "parent_channel_code",
            "distribution_category",
            "monetization_model",
            "is_active",
            "effective_from",
        ],
        BASE_CHANNELS,
    )

    cw_path = batch_dir / "crm_reference_crosswalk.csv"
    _write_csv(
        cw_path,
        [
            "crosswalk_id",
            "domain",
            "source_system",
            "source_code",
            "canonical_code",
            "mapping_status",
            "effective_from",
            "approved_by",
        ],
        BASE_CROSSWALK,
    )

    rat_path = batch_dir / "regulatory_content_ratings.csv"
    _write_csv(
        rat_path,
        ["rating_code", "rating_name", "min_viewer_age", "regulatory_board", "compliance_mandatory"],
        BASE_RATINGS,
    )

    base_ingest = datetime(2026, 12, 18, 12, 0, 0, tzinfo=timezone.utc)
    events: list[dict[str, Any]] = []
    ground_truth: dict[str, dict[str, Any]] = {}

    # 286 normal on-time events
    for seq in range(1, 287):
        ev = _make_clean_event(rng, seq, "B1", base_ingest, lag_hours_range=(0.5, 6.0))
        events.append(ev)
        ground_truth[ev["record_id"]] = {"fault_type": "NONE", "high_risk": 0}

    # 6 minor late-arriving events (14h to 20h lag, still <= 24h SLA breach limit)
    for idx in range(6):
        seq = 287 + idx
        ev = _make_clean_event(rng, seq, "B1", base_ingest, lag_hours_range=(14.0, 20.5))
        events.append(ev)
        ground_truth[ev["record_id"]] = {"fault_type": "LATE_WITHIN_GRACE", "high_risk": 0}

    # 8 exact partner retry duplicates of earlier events (different transport record_id, identical event_id)
    for idx in range(8):
        seq = 293 + idx
        orig = dict(events[idx * 10])
        dup = dict(orig)
        dup["record_id"] = f"REC-B1-DUP-{seq:04d}"
        dup["ingest_ts"] = _iso(base_ingest + timedelta(minutes=5))
        events.append(dup)
        ground_truth[dup["record_id"]] = {"fault_type": "EXACT_DUPLICATE_RETRY", "high_risk": 0}

    events_path = batch_dir / "partner_media_events.ndjson"
    with open(events_path, "w", encoding="utf-8") as fh:
        for ev in events:
            fh.write(json.dumps(ev) + "\n")

    gt_path = batch_dir / "ground_truth_labels.json"
    gt_payload = {
        "batch_id": batch_id,
        "batch_is_anomalous": False,
        "records": ground_truth,
    }
    gt_path.write_text(json.dumps(gt_payload, indent=2), encoding="utf-8")

    return GeneratedBatchManifest(
        batch_id=batch_id,
        batch_dir=batch_dir,
        files={
            "erp_territories_hierarchy": terr_path,
            "erp_channel_hierarchy": chan_path,
            "crm_reference_crosswalk": cw_path,
            "regulatory_content_ratings": rat_path,
            "partner_media_events": events_path,
            "ground_truth_labels": gt_path,
        },
        event_count=len(events),
        expected_fault_summary={
            "normal_valid": 286,
            "late_within_grace": 6,
            "exact_duplicates": 8,
            "quarantined": 0,
        },
    )


def generate_fault_batch(output_root: Path = DEFAULT_SAMPLE_BATCHES_DIR) -> GeneratedBatchManifest:
    """Generate batch_002_fault with controlled schema drift, unmapped codes, hierarchy cycle/orphan,
    duplicate burst, malformed values, and 72h delayed drop."""
    batch_id = "batch_002_fault"
    batch_dir = output_root / batch_id
    batch_dir.mkdir(parents=True, exist_ok=True)
    rng = random.Random(2026121902)

    # Inject two realistic ERP hierarchy faults:
    #   1) Parent-child cycle: EMEA_BENELUX -> BENELUX while BENELUX -> EMEA_BENELUX
    #   2) Orphan parent: LATAM_SOUTH -> UNKNOWN_REGION_99
    faulty_territories = []
    for row in BASE_TERRITORIES:
        code = row[0]
        if code == "EMEA_BENELUX":
            faulty_territories.append(
                ("EMEA_BENELUX", "Benelux Rights Cluster", "BENELUX", "EU-BNL", "EMEA", 0.05, True, "2026-12-19")
            )
        elif code == "LATAM_SOUTH":
            faulty_territories.append(
                ("LATAM_SOUTH", "Southern Cone & Brazil", "UNKNOWN_REGION_99", "LATAM-SOUTH", "LATAM", 0.10, True, "2026-12-19")
            )
        else:
            faulty_territories.append(row)

    terr_path = batch_dir / "erp_territories_hierarchy.csv"
    _write_csv(
        terr_path,
        [
            "territory_code",
            "territory_name",
            "parent_territory_code",
            "iso_region",
            "global_macro_region",
            "royalty_withholding_rate",
            "is_active",
            "effective_from",
        ],
        faulty_territories,
    )

    chan_path = batch_dir / "erp_channel_hierarchy.csv"
    _write_csv(
        chan_path,
        [
            "channel_code",
            "channel_name",
            "parent_channel_code",
            "distribution_category",
            "monetization_model",
            "is_active",
            "effective_from",
        ],
        BASE_CHANNELS,
    )

    cw_path = batch_dir / "crm_reference_crosswalk.csv"
    _write_csv(
        cw_path,
        [
            "crosswalk_id",
            "domain",
            "source_system",
            "source_code",
            "canonical_code",
            "mapping_status",
            "effective_from",
            "approved_by",
        ],
        BASE_CROSSWALK,
    )

    rat_path = batch_dir / "regulatory_content_ratings.csv"
    _write_csv(
        rat_path,
        ["rating_code", "rating_name", "min_viewer_age", "regulatory_board", "compliance_mandatory"],
        BASE_RATINGS,
    )

    base_ingest = datetime(2026, 12, 19, 10, 0, 0, tzinfo=timezone.utc)
    events: list[dict[str, Any]] = []
    ground_truth: dict[str, dict[str, Any]] = {}
    seq = 1

    # 1. 210 clean valid events (avoiding BENELUX/BR so broken hierarchy impact is strictly isolated & measurable)
    safe_eu_terrs = ["SF_UK_IE", "SF_FRANCE", "SF_NORDICS"]
    for _ in range(210):
        ev = _make_clean_event(rng, seq, "B2", base_ingest, lag_hours_range=(0.5, 5.5))
        if ev["partner_id"] == "STREAMFLIX_EU":
            ev["partner_territory_code"] = rng.choice(safe_eu_terrs)
        elif ev["partner_id"] == "ADPULSE_NA":
            ev["partner_territory_code"] = rng.choice(["NA_USA", "NA_CAN"])
        events.append(ev)
        ground_truth[ev["record_id"]] = {"fault_type": "NONE", "high_risk": 0}
        seq += 1

    # 2. 18 Schema Evolution events from STREAMFLIX_EU (v2.1-beta with unexpected fields drm_tier_code, ad_pod_position)
    for _ in range(18):
        ev = _make_clean_event(
            rng, seq, "B2", base_ingest, partner_override="STREAMFLIX_EU", payload_version="v2.1-beta"
        )
        ev["partner_territory_code"] = rng.choice(["SF_NORDICS", "SF_UK_IE"])
        ev["drm_tier_code"] = rng.choice(["WIDEVINE_L1", "FAIRPLAY_UHD"])
        ev["ad_pod_position"] = rng.choice(["PRE_ROLL", "MID_ROLL_1"])
        events.append(ev)
        ground_truth[ev["record_id"]] = {"fault_type": "SCHEMA_EVOLUTION", "high_risk": 0}
        seq += 1

    # 3. 18 Delayed 72h-84h SLA breach events (otherwise valid codes, so routed with SLA_BREACH flag)
    for _ in range(18):
        ev = _make_clean_event(
            rng, seq, "B2", base_ingest, partner_override="SYNDICATE_APAC", lag_hours_range=(72.0, 84.0)
        )
        events.append(ev)
        ground_truth[ev["record_id"]] = {"fault_type": "FRESHNESS_SLA_BREACH", "high_risk": 0}
        seq += 1

    # 4. 28 Duplicate burst records (exceeding 8% batch uniqueness threshold -> DQ-UNQ-001 FAIL)
    for idx in range(28):
        orig = dict(events[idx * 4])
        dup = dict(orig)
        dup["record_id"] = f"REC-B2-DUP-{seq:04d}"
        dup["ingest_ts"] = _iso(base_ingest + timedelta(minutes=12))
        events.append(dup)
        ground_truth[dup["record_id"]] = {"fault_type": "DUPLICATE_BURST", "high_risk": 0}
        seq += 1

    # 5. 14 High-exposure Unmapped Territory & Rating Reference Codes (DOWNSTREAM_DEPENDENCY -> Quarantine)
    for idx in range(14):
        ev = _make_clean_event(
            rng,
            seq,
            "B2",
            base_ingest,
            partner_override="STREAMFLIX_EU",
            lag_hours_range=(28.0, 74.0) if idx < 8 else (2.0, 9.0),
            payload_version="v2.1-beta" if idx < 6 else "v1.1",
        )
        ev["partner_territory_code"] = "TERR_NORDICS_BALTIC_X9" if idx < 10 else "UK-NI-2026"
        if idx < 8:
            ev["partner_rating_code"] = "TV-14-PLUS-V2"
            ev["drm_tier_code"] = "WIDEVINE_L1"
        ev["impressions"] = rng.randint(140_000, 380_000)
        ev["gross_revenue_usd"] = round(rng.uniform(8_500.0, 24_000.0), 2)
        ev["royalty_settlement_usd"] = round(ev["gross_revenue_usd"] * 0.36, 2)
        events.append(ev)
        ground_truth[ev["record_id"]] = {"fault_type": "UNMAPPED_REFERENCE_HIGH_EXPOSURE", "high_risk": 1}
        seq += 1

    # 6. 10 Broken Hierarchy Dependency Events (referencing BENELUX/DE/FR under EMEA_WEST cycle or BR under LATAM_SOUTH orphan)
    for idx in range(10):
        is_eu_cycle = idx < 6
        ev = _make_clean_event(
            rng,
            seq,
            "B2",
            base_ingest,
            partner_override="STREAMFLIX_EU" if is_eu_cycle else "ADPULSE_NA",
            lag_hours_range=(6.0, 36.0),
        )
        ev["partner_territory_code"] = "SF_BENELUX" if is_eu_cycle else "LATAM_BRAZIL"
        ev["partner_rating_code"] = "PEGI_18" if is_eu_cycle else "TVMA_US"
        ev["impressions"] = rng.randint(95_000, 260_000)
        ev["gross_revenue_usd"] = round(rng.uniform(6_200.0, 17_500.0), 2)
        ev["royalty_settlement_usd"] = round(ev["gross_revenue_usd"] * 0.34, 2)
        events.append(ev)
        ground_truth[ev["record_id"]] = {"fault_type": "BROKEN_HIERARCHY_DEPENDENCY", "high_risk": 1}
        seq += 1

    # 7. 22 Source Data Defect Events (mix of small-value malformed records and 4 high-value negative/corrupt settlement records)
    for idx in range(22):
        ev = _make_clean_event(rng, seq, "B2", base_ingest, partner_override="ADPULSE_NA", lag_hours_range=(1.0, 8.0))
        ev["partner_territory_code"] = "NA_USA"
        if idx < 4:
            # High-exposure negative royalty / settlement reversal defect
            ev["gross_revenue_usd"] = round(rng.uniform(9_000.0, 19_000.0), 2)
            ev["royalty_settlement_usd"] = -round(rng.uniform(4_500.0, 9_500.0), 2)
            ev["partner_rating_code"] = "TVMA_US"
            ground_truth[ev["record_id"]] = {"fault_type": "NEGATIVE_HIGH_VALUE_SETTLEMENT", "high_risk": 1}
        elif idx < 11:
            # Low-exposure minor negative/zero impression defect
            ev["gross_revenue_usd"] = round(rng.uniform(35.0, 240.0), 2)
            ev["impressions"] = -100 if idx % 2 == 0 else 0
            ev["partner_rating_code"] = "TV-G"
            ground_truth[ev["record_id"]] = {"fault_type": "MINOR_DOMAIN_DEFECT", "high_risk": 0}
        elif idx < 17:
            # Invalid currency or null required key on small test records
            ev["gross_revenue_usd"] = round(rng.uniform(40.0, 310.0), 2)
            ev["royalty_settlement_usd"] = round(ev["gross_revenue_usd"] * 0.25, 2)
            ev["partner_rating_code"] = "TV-G"
            if idx % 2 == 0:
                ev["currency_code"] = "CRYPTO_X"
            else:
                ev["asset_id"] = None
            ground_truth[ev["record_id"]] = {"fault_type": "MINOR_COMPLETENESS_DEFECT", "high_risk": 0}
        else:
            # Malformed timestamp on low-value records
            ev["gross_revenue_usd"] = round(rng.uniform(25.0, 190.0), 2)
            ev["royalty_settlement_usd"] = round(ev["gross_revenue_usd"] * 0.25, 2)
            ev["partner_rating_code"] = "TV-PG"
            ev["event_ts"] = "2026-13-45T99:00:00Z"
            ground_truth[ev["record_id"]] = {"fault_type": "MINOR_TIMESTAMP_DEFECT", "high_risk": 0}
        events.append(ev)
        seq += 1

    events_path = batch_dir / "partner_media_events.ndjson"
    with open(events_path, "w", encoding="utf-8") as fh:
        for ev in events:
            fh.write(json.dumps(ev) + "\n")

    gt_path = batch_dir / "ground_truth_labels.json"
    gt_payload = {
        "batch_id": batch_id,
        "batch_is_anomalous": True,
        "records": ground_truth,
    }
    gt_path.write_text(json.dumps(gt_payload, indent=2), encoding="utf-8")

    return GeneratedBatchManifest(
        batch_id=batch_id,
        batch_dir=batch_dir,
        files={
            "erp_territories_hierarchy": terr_path,
            "erp_channel_hierarchy": chan_path,
            "crm_reference_crosswalk": cw_path,
            "regulatory_content_ratings": rat_path,
            "partner_media_events": events_path,
            "ground_truth_labels": gt_path,
        },
        event_count=len(events),
        expected_fault_summary={
            "normal_valid": 210,
            "schema_evolution_valid": 18,
            "delayed_72h_valid": 18,
            "duplicate_burst": 28,
            "unmapped_reference_quarantine": 14,
            "broken_hierarchy_quarantine": 10,
            "source_defect_quarantine": 22,
        },
    )


def generate_all_sample_batches(output_root: Path = DEFAULT_SAMPLE_BATCHES_DIR) -> dict[str, GeneratedBatchManifest]:
    happy = generate_happy_batch(output_root)
    fault = generate_fault_batch(output_root)
    return {happy.batch_id: happy, fault.batch_id: fault}


if __name__ == "__main__":
    manifests = generate_all_sample_batches()
    for bid, mf in manifests.items():
        print(f"Generated {bid}: {mf.event_count} events -> {mf.batch_dir} ({mf.expected_fault_summary})")
