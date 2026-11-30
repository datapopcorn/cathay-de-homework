-- Singular test: proves zero silent row drops for the current batch(es) in transient raw.transactions.
-- Every loaded raw row must be classified as either valid in stg_transactions or present in mart_quarantine_transactions.

WITH counts AS (
    SELECT
        (SELECT COUNT(*) FROM {{ source('raw', 'transactions') }}) AS raw_cnt,
        (SELECT COUNT(*) FROM {{ ref('stg_transactions') }} WHERE is_valid = TRUE) AS valid_cnt,
        (
            SELECT COUNT(*)
            FROM {{ ref('mart_quarantine_transactions') }}
            WHERE batch_date IN (SELECT DISTINCT batch_date FROM {{ source('raw', 'transactions') }})
        ) AS quarantine_cnt
)
SELECT *
FROM counts
WHERE raw_cnt != valid_cnt + quarantine_cnt
