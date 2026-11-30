-- Singular test: verifies composite primary key (transaction_date, currency) uniqueness in mart_daily_summary.

SELECT
    transaction_date,
    currency,
    COUNT(*) AS dup_count
FROM {{ ref('mart_daily_summary') }}
GROUP BY transaction_date, currency
HAVING COUNT(*) > 1

