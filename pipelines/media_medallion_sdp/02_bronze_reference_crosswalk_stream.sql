-- Bronze Layer (amit_kundu.bronze): Auto Loader streaming ingestion of CRM reference code crosswalk CSV extracts
CREATE OR REFRESH STREAMING TABLE amit_kundu.bronze.sdp_raw_crosswalk_stream
COMMENT 'SDP Bronze Streaming Table: Auto Loader ingestion of CRM reference crosswalk CSV extracts from UC Volume raw_landing'
AS
SELECT
  crosswalk_id,
  domain,
  source_system,
  source_code,
  canonical_code,
  mapping_status,
  effective_from,
  approved_by,
  _rescued_data,
  _metadata.file_path AS source_file_path,
  current_timestamp() AS sdp_ingested_at
FROM STREAM read_files(
  '/Volumes/amit_kundu/bronze/raw_landing/',
  format => 'csv',
  header => true,
  recursiveFileLookup => true,
  pathGlobFilter => 'crm_reference_crosswalk.csv'
);
