-- Bronze Layer (amit_kundu.bronze): Auto Loader streaming ingestion of partner NDJSON media events
CREATE OR REFRESH STREAMING TABLE amit_kundu.bronze.sdp_raw_partner_events_stream
CLUSTER BY (partner_id)
COMMENT 'SDP Bronze Streaming Table: Auto Loader ingestion of partner playout and royalty NDJSON feeds from UC Volume raw_landing'
AS
SELECT
  record_id,
  event_id,
  partner_id,
  COALESCE(payload_version, 'v1.0') AS payload_version,
  asset_id,
  content_title,
  genre_code,
  partner_territory_code,
  partner_channel_code,
  partner_rating_code,
  currency_code,
  CAST(impressions AS BIGINT) AS impressions,
  CAST(gross_revenue_usd AS DOUBLE) AS gross_revenue_usd,
  CAST(royalty_settlement_usd AS DOUBLE) AS royalty_settlement_usd,
  CAST(event_ts AS STRING) AS event_ts,
  CAST(ingest_ts AS STRING) AS ingest_ts,
  _rescued_data,
  _metadata.file_path AS source_file_path,
  current_timestamp() AS sdp_ingested_at
FROM STREAM read_files(
  '/Volumes/amit_kundu/bronze/raw_landing/',
  format => 'json',
  recursiveFileLookup => true,
  pathGlobFilter => '*.ndjson',
  schemaHints => 'record_id STRING, event_id STRING, partner_id STRING, payload_version STRING, asset_id STRING, content_title STRING, genre_code STRING, partner_territory_code STRING, partner_channel_code STRING, partner_rating_code STRING, currency_code STRING, impressions BIGINT, gross_revenue_usd DOUBLE, royalty_settlement_usd DOUBLE, event_ts STRING, ingest_ts STRING'
);
