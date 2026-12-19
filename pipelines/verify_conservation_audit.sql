-- Final SQL Warehouse Gate Task: Asserts 100% Row & Financial Conservation across amit_kundu.{bronze,silver,gold}
SELECT
  COUNT(*) AS reconciliation_checkpoints,
  SUM(ABS(row_variance)) AS total_row_variance,
  ROUND(SUM(ABS(financial_variance_usd)), 2) AS total_usd_variance,
  ASSERT_TRUE(COUNT(*) >= 4, 'Expected at least 4 reconciliation audit checkpoints') AS checkpoints_verified,
  ASSERT_TRUE(SUM(ABS(row_variance)) = 0, 'Row conservation violated: row_variance != 0') AS row_conservation_verified,
  ASSERT_TRUE(SUM(ABS(financial_variance_usd)) < 0.01, 'Financial conservation violated: financial_variance_usd >= 0.01') AS financial_conservation_verified
FROM amit_kundu.gold.gold_reconciliation_audit;
