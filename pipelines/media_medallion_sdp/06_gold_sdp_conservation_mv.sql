-- Gold Layer (amit_kundu.gold): Materialized View enforcing 100% SDP Bronze == Validated + Quarantine conservation
CREATE OR REFRESH MATERIALIZED VIEW amit_kundu.gold.sdp_medallion_recon_summary_mv (
  CONSTRAINT zero_sdp_row_loss EXPECT (row_variance = 0) ON VIOLATION FAIL UPDATE
)
COMMENT 'SDP Gold Materialized View: Verifies 100% row conservation across SDP Bronze, Validated Silver, and Quarantine Silver'
AS
WITH b AS (
  SELECT COUNT(*) AS bronze_rows FROM amit_kundu.bronze.sdp_raw_partner_events_stream
),
v AS (
  SELECT COUNT(*) AS valid_rows FROM amit_kundu.silver.sdp_partner_events_validated
),
q AS (
  SELECT COUNT(*) AS quarantine_rows FROM amit_kundu.silver.sdp_partner_events_quarantine
)
SELECT
  b.bronze_rows,
  v.valid_rows,
  q.quarantine_rows,
  (b.bronze_rows - (v.valid_rows + q.quarantine_rows)) AS row_variance,
  (b.bronze_rows = (v.valid_rows + q.quarantine_rows)) AS conservation_balanced
FROM b
CROSS JOIN v
CROSS JOIN q;
