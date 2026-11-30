{{
    config(
        materialized='incremental',
        incremental_strategy='append',
        pre_hook="{% if is_incremental() %} DELETE FROM {{ this }} WHERE batch_date IN (SELECT DISTINCT batch_date FROM {{ ref('stg_transactions') }}) {% else %} SELECT 1 {% endif %}"
    )
}}

SELECT
    transaction_id,
    customer_id,
    transaction_time_raw AS transaction_time,
    amount_raw AS amount,
    status,
    currency,
    error_code,
    error_detail,
    batch_date,
    source_file,
    source_row_num,
    raw_payload,
    ingested_at
FROM {{ ref('stg_transactions') }}
WHERE is_valid = FALSE
ORDER BY batch_date, source_row_num
