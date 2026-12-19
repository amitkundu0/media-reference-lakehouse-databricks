-- Silver Layer (amit_kundu.silver): Validated partner events with 6 Declarative Data Quality Expectations
CREATE OR REFRESH STREAMING TABLE amit_kundu.silver.sdp_partner_events_validated (
  CONSTRAINT valid_required_keys EXPECT (
    event_id IS NOT NULL
    AND partner_id IS NOT NULL
    AND asset_id IS NOT NULL
    AND partner_territory_code IS NOT NULL
    AND partner_channel_code IS NOT NULL
    AND partner_rating_code IS NOT NULL
  ) ON VIOLATION DROP ROW,
  CONSTRAINT valid_monetary_and_impressions EXPECT (
    gross_revenue_usd IS NOT NULL
    AND gross_revenue_usd >= 0
    AND royalty_settlement_usd IS NOT NULL
    AND royalty_settlement_usd >= 0
    AND impressions IS NOT NULL
    AND impressions > 0
  ) ON VIOLATION DROP ROW,
  CONSTRAINT valid_iso_currency EXPECT (
    currency_code IN ('USD', 'EUR', 'GBP', 'JPY', 'SEK', 'AUD', 'INR')
  ) ON VIOLATION DROP ROW,
  CONSTRAINT valid_timestamps EXPECT (
    event_timestamp IS NOT NULL
    AND ingest_timestamp IS NOT NULL
  ) ON VIOLATION DROP ROW,
  CONSTRAINT expected_payload_version_warn EXPECT (
    payload_version IN ('v1.0', 'v1.1')
  ),
  CONSTRAINT sla_freshness_24h_warn EXPECT (
    freshness_lag_hours <= 24.0
  )
)
CLUSTER BY (partner_id)
COMMENT 'SDP Silver Streaming Table: Validated partner events enforcing 6 declarative expectations (4 DROP ROW + 2 WARN)'
AS
SELECT
  record_id,
  event_id,
  partner_id,
  payload_version,
  asset_id,
  content_title,
  genre_code,
  partner_territory_code,
  partner_channel_code,
  partner_rating_code,
  currency_code,
  impressions,
  gross_revenue_usd,
  royalty_settlement_usd,
  event_ts,
  ingest_ts,
  try_to_timestamp(event_ts) AS event_timestamp,
  try_to_timestamp(ingest_ts) AS ingest_timestamp,
  ROUND(
    (unix_timestamp(try_to_timestamp(ingest_ts)) - unix_timestamp(try_to_timestamp(event_ts))) / 3600.0,
    2
  ) AS freshness_lag_hours,
  _rescued_data,
  source_file_path,
  sdp_ingested_at
FROM STREAM(amit_kundu.bronze.sdp_raw_partner_events_stream);
