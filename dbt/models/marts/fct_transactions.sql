{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key='transaction_id'
    )
}}

WITH incoming AS (
    SELECT
        transaction_id,
        customer_id,
        transaction_time,
        transaction_date,
        amount,
        status,
        currency,
        batch_date,
        source_file,
        ingested_at
    FROM {{ ref('stg_transactions') }}
    WHERE is_valid = TRUE
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY transaction_id
        ORDER BY batch_date DESC, source_row_num DESC
    ) = 1
)

SELECT
    i.transaction_id,
    i.customer_id,
    i.transaction_time,
    i.transaction_date,
    i.amount,
    i.status,
    i.currency,
    i.batch_date,
    i.source_file,
    i.ingested_at
FROM incoming i
{% if is_incremental() %}
LEFT JOIN {{ this }} existing
  ON i.transaction_id = existing.transaction_id
WHERE existing.transaction_id IS NULL
   OR i.batch_date >= existing.batch_date
{% endif %}
