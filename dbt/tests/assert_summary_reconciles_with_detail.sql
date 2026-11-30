-- Singular test: reconciles mart_daily_summary against direct aggregation of deduplicated SUCCESS transactions.
-- Guarantees zero drift, zero ghost rows, and exact DECIMAL(18, 2) reconciliation.

WITH expected AS (
    SELECT
        transaction_date,
        currency,
        COUNT(*) AS expected_count,
        CAST(SUM(amount) AS DECIMAL(18, 2)) AS expected_amount
    FROM {{ ref('fct_transactions') }}
    WHERE status = 'SUCCESS'
    GROUP BY transaction_date, currency
),

actual AS (
    SELECT
        transaction_date,
        currency,
        transaction_count AS actual_count,
        total_amount AS actual_amount
    FROM {{ ref('mart_daily_summary') }}
)

SELECT
    COALESCE(e.transaction_date, a.transaction_date) AS transaction_date,
    COALESCE(e.currency, a.currency) AS currency,
    e.expected_count,
    a.actual_count,
    e.expected_amount,
    a.actual_amount
FROM expected e
FULL OUTER JOIN actual a
  ON e.transaction_date = a.transaction_date
 AND e.currency = a.currency
WHERE e.expected_count IS DISTINCT FROM a.actual_count
   OR e.expected_amount IS DISTINCT FROM a.actual_amount
