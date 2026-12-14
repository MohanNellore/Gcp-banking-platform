INSERT INTO `banking_gold.daily_account_balance`
SELECT
  a.account_sk,
  a.account_id,
  a.customer_id,
  CAST(a.balance AS NUMERIC) AS balance,
  CURRENT_DATE() AS balance_date
FROM `banking_silver.dim_account` a
WHERE a.is_current = TRUE;