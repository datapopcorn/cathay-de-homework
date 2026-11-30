{{ config(materialized='view') }}

WITH raw_src AS (
    SELECT
        NULLIF(TRIM(transaction_id), '') AS transaction_id,
        NULLIF(TRIM(customer_id), '') AS customer_id,
        transaction_time AS transaction_time_raw,
        COALESCE(
            TRY_STRPTIME(TRIM(transaction_time), '%Y-%m-%d %H:%M:%S'),
            TRY_STRPTIME(TRIM(transaction_time), '%Y/%m/%d %H:%M:%S')
        ) AS transaction_time,
        amount AS amount_raw,
        TRY_CAST(NULLIF(TRIM(amount), '') AS DECIMAL(18, 2)) AS amount,
        NULLIF(UPPER(TRIM(status)), '') AS status,
        currency AS currency_raw,
        COALESCE(NULLIF(UPPER(TRIM(currency)), ''), 'UNKNOWN') AS currency,
        batch_date,
        source_file,
        source_row_num,
        raw_payload,
        ingested_at
    FROM {{ source('raw', 'transactions') }}
),

base_classified AS (
    SELECT
        transaction_id,
        customer_id,
        transaction_time_raw,
        transaction_time,
        CAST(transaction_time AS DATE) AS transaction_date,
        amount_raw,
        amount,
        status,
        currency_raw,
        currency,
        CASE
            WHEN transaction_id IS NULL THEN 'MISSING_TRANSACTION_ID'
            WHEN customer_id IS NULL THEN 'MISSING_CUSTOMER_ID'
            WHEN transaction_time IS NULL THEN 'INVALID_TRANSACTION_TIME'
            WHEN CAST(transaction_time AS DATE) > batch_date THEN 'FUTURE_TRANSACTION_DATE'
            WHEN amount IS NULL THEN 'MISSING_OR_INVALID_AMOUNT'
            WHEN status IS NULL THEN 'MISSING_STATUS'
            ELSE NULL
        END AS base_error_code,
        CASE
            WHEN transaction_id IS NULL THEN 'transaction_id is empty or null'
            WHEN customer_id IS NULL THEN 'customer_id is empty or null'
            WHEN transaction_time IS NULL THEN
                'Unparseable transaction_time: ' || COALESCE(transaction_time_raw, '<NULL>')
            WHEN CAST(transaction_time AS DATE) > batch_date THEN
                'transaction_date (' || CAST(CAST(transaction_time AS DATE) AS VARCHAR)
                || ') exceeds batch_date (' || CAST(batch_date AS VARCHAR) || ')'
            WHEN amount IS NULL THEN
                'Missing or non-numeric amount: ' || COALESCE(amount_raw, '<NULL>')
            WHEN status IS NULL THEN 'status is empty or null'
            ELSE NULL
        END AS base_error_detail,
        batch_date,
        source_file,
        source_row_num,
        raw_payload,
        ingested_at
    FROM raw_src
),

with_fingerprint AS (
    SELECT
        *,
        CASE
            WHEN base_error_code IS NULL THEN
                customer_id
                || '|' || CAST(transaction_time AS VARCHAR)
                || '|' || CAST(amount AS VARCHAR)
                || '|' || status
                || '|' || currency
            ELSE NULL
        END AS row_fingerprint
    FROM base_classified
),

with_conflict_check AS (
    SELECT
        *,
        CASE
            WHEN base_error_code IS NULL
             AND MIN(row_fingerprint) OVER (
                     PARTITION BY batch_date, source_file, transaction_id
                 )
                 != MAX(row_fingerprint) OVER (
                     PARTITION BY batch_date, source_file, transaction_id
                 )
            THEN TRUE
            ELSE FALSE
        END AS has_intra_file_pk_conflict
    FROM with_fingerprint
)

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
    (base_error_code IS NULL AND NOT has_intra_file_pk_conflict) AS is_valid,
    CASE
        WHEN base_error_code IS NOT NULL THEN base_error_code
        WHEN has_intra_file_pk_conflict THEN 'INTRA_FILE_PK_CONFLICT'
        ELSE NULL
    END AS error_code,
    CASE
        WHEN base_error_detail IS NOT NULL THEN base_error_detail
        WHEN has_intra_file_pk_conflict THEN
            'Conflicting attribute values for duplicate transaction_id '
            || transaction_id || ' within ' || source_file
        ELSE NULL
    END AS error_detail,
    batch_date,
    source_file,
    source_row_num,
    raw_payload,
    ingested_at
FROM with_conflict_check
