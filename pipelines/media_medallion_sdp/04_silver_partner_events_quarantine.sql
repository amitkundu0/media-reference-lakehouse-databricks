-- Silver Layer (amit_kundu.silver): Quarantine stream capturing every source defect dropped by Silver expectations
CREATE OR REFRESH STREAMING TABLE amit_kundu.silver.sdp_partner_events_quarantine
CLUSTER BY (partner_id)
COMMENT 'SDP Silver Quarantine Streaming Table: Isolates malformed, null-key, negative-monetary, and invalid-currency partner records'
AS
SELECT
  record_id,
  event_id,
  partner_id,
  payload_version,
  asset_id,
  partner_territory_code,
  partner_channel_code,
  partner_rating_code,
  currency_code,
  impressions,
  gross_revenue_usd,
  royalty_settlement_usd,
  event_ts,
  ingest_ts,
  CASE
    WHEN try_to_timestamp(event_ts) IS NULL OR try_to_timestamp(ingest_ts) IS NULL THEN 'INVALID_TIMESTAMP'
    WHEN event_id IS NULL OR partner_id IS NULL OR asset_id IS NULL OR partner_territory_code IS NULL OR partner_channel_code IS NULL OR partner_rating_code IS NULL THEN 'MISSING_REQUIRED_KEY'
    WHEN gross_revenue_usd IS NULL OR gross_revenue_usd < 0 OR royalty_settlement_usd IS NULL OR royalty_settlement_usd < 0 OR impressions IS NULL OR impressions <= 0 THEN 'NEGATIVE_OR_ZERO_DOMAIN'
    WHEN currency_code NOT IN ('USD', 'EUR', 'GBP', 'JPY', 'SEK', 'AUD', 'INR') THEN 'UNSUPPORTED_CURRENCY'
    ELSE 'OTHER_SOURCE_DEFECT'
  END AS quarantine_reason,
  _rescued_data,
  source_file_path,
  current_timestamp() AS quarantined_at
FROM STREAM(amit_kundu.bronze.sdp_raw_partner_events_stream)
WHERE
  event_id IS NULL
  OR partner_id IS NULL
  OR asset_id IS NULL
  OR partner_territory_code IS NULL
  OR partner_channel_code IS NULL
  OR partner_rating_code IS NULL
  OR gross_revenue_usd IS NULL
  OR gross_revenue_usd < 0
  OR royalty_settlement_usd IS NULL
  OR royalty_settlement_usd < 0
  OR impressions IS NULL
  OR impressions <= 0
  OR currency_code NOT IN ('USD', 'EUR', 'GBP', 'JPY', 'SEK', 'AUD', 'INR')
  OR try_to_timestamp(event_ts) IS NULL
  OR try_to_timestamp(ingest_ts) IS NULL;
