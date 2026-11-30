{{
    config(
        materialized='incremental',
        incremental_strategy='append'
    )
}}

SELECT
    transaction_id,
    customer_id,
    transaction_time,
    transaction_date,
    amount,
    status,
    currency,
    transaction_time_raw,
    amount_raw,
    currency_raw,
    is_valid,
    error_code,
    error_detail,
    batch_date,
    source_file,
    source_row_num,
    raw_payload,
    ingested_at,
    '{{ var("run_id", "manual_cli") }}' AS run_id,
    CURRENT_TIMESTAMP AS loaded_at
FROM {{ ref('stg_transactions') }}
