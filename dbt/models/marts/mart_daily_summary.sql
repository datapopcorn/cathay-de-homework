-- depends_on: {{ ref('stg_transactions') }}
{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key='transaction_date'
    )
}}

{%- set batch_dates = var('batch_dates', []) -%}
{%- set lookback_days = var('lookback_days', 2) -%}

SELECT
    transaction_date,
    currency,
    COUNT(*) AS transaction_count,
    CAST(SUM(amount) AS DECIMAL(18, 2)) AS total_amount,
    CURRENT_TIMESTAMP AS updated_at
FROM {{ ref('fct_transactions') }}
WHERE status = 'SUCCESS'
{% if is_incremental() and (batch_dates | length) > 0 %}
  AND (
      transaction_date BETWEEN
          CAST('{{ batch_dates | min }}' AS DATE) - INTERVAL {{ lookback_days }} DAY
          AND CAST('{{ batch_dates | max }}' AS DATE)
      OR transaction_date IN (
          SELECT DISTINCT transaction_date
          FROM {{ ref('stg_transactions') }}
          WHERE is_valid = TRUE
            AND transaction_date IS NOT NULL
      )
  )
{% endif %}
GROUP BY
    transaction_date,
    currency
