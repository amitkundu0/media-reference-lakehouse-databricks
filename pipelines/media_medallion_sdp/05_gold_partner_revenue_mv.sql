-- Gold Layer (amit_kundu.gold): Materialized View aggregating validated partner revenue across canonical crosswalks
CREATE OR REFRESH MATERIALIZED VIEW amit_kundu.gold.sdp_partner_revenue_summary_mv
CLUSTER BY (partner_id, canonical_territory_code)
COMMENT 'SDP Gold Materialized View: Partner revenue, impressions, and SLA lag harmonized against CRM crosswalks'
AS
WITH dedup_crosswalk AS (
  SELECT
    domain,
    source_system,
    source_code,
    MAX(canonical_code) AS canonical_code
  FROM amit_kundu.bronze.sdp_raw_crosswalk_stream
  WHERE mapping_status = 'ACTIVE'
  GROUP BY ALL
)
SELECT
  v.partner_id,
  COALESCE(cw_t.canonical_code, 'UNMAPPED_PARTNER_CODE') AS canonical_territory_code,
  COALESCE(cw_c.canonical_code, 'UNMAPPED_CHANNEL') AS canonical_channel_code,
  v.payload_version,
  COUNT(*) AS event_rows,
  COUNT(DISTINCT v.event_id) AS unique_events,
  SUM(v.impressions) AS total_impressions,
  ROUND(SUM(v.gross_revenue_usd), 2) AS gross_revenue_usd,
  ROUND(SUM(v.royalty_settlement_usd), 2) AS royalty_settlement_usd,
  ROUND(MAX(v.freshness_lag_hours), 2) AS max_freshness_lag_hours
FROM amit_kundu.silver.sdp_partner_events_validated v
LEFT JOIN dedup_crosswalk cw_t
  ON cw_t.domain = 'TERRITORY'
  AND cw_t.source_system = v.partner_id
  AND cw_t.source_code = v.partner_territory_code
LEFT JOIN dedup_crosswalk cw_c
  ON cw_c.domain = 'CHANNEL'
  AND cw_c.source_system = v.partner_id
  AND cw_c.source_code = v.partner_channel_code
GROUP BY ALL;
