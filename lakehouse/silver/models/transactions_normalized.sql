{{
    config(
        materialized='incremental',
        unique_key='transaction_id',
        incremental_strategy='merge',
        partition_by={'field': 'txn_date', 'data_type': 'date', 'granularity': 'day'},
        tags=['silver', 'financial', 'transactions']
    )
}}

WITH raw AS (
    SELECT *
    FROM {{ source('bronze', 'financial_txn') }}
    {% if is_incremental() %}
        WHERE _ingested_at > (SELECT MAX(_ingested_at) FROM {{ this }})
    {% endif %}
),

deduplicated AS (
    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY transaction_id
            ORDER BY _ingested_at DESC
        ) AS _row_num
    FROM raw
    WHERE transaction_id IS NOT NULL
      AND account_id IS NOT NULL
),

normalized AS (
    SELECT
        transaction_id,
        account_id,
        merchant_id,
        merchant_name,
        merchant_category_code,
        merchant_category_name,
        UPPER(merchant_country)                         AS merchant_country,
        merchant_city,
        merchant_state,
        transaction_type,
        ROUND(ABS(amount), 2)                           AS amount,
        UPPER(currency)                                 AS currency,
        CASE
            WHEN currency = 'USD' THEN ROUND(ABS(amount), 2)
            WHEN currency = 'EUR' THEN ROUND(ABS(amount) * 1.08, 2)
            WHEN currency = 'GBP' THEN ROUND(ABS(amount) * 1.27, 2)
            WHEN currency = 'CAD' THEN ROUND(ABS(amount) * 0.74, 2)
            ELSE ROUND(ABS(amount), 2)
        END                                             AS amount_usd,
        card_network,
        card_last_four,
        authorization_code,
        COALESCE(is_online, FALSE)                      AS is_online,
        COALESCE(is_international, FALSE)               AS is_international,
        COALESCE(is_recurring, FALSE)                   AS is_recurring,
        COALESCE(is_fraud_flag, FALSE)                  AS is_fraud_flag,
        COALESCE(fraud_score, 0.0)                      AS fraud_score,
        channel,
        LOWER(status)                                   AS status,
        decline_reason,
        TRY_CAST(event_timestamp AS TIMESTAMP)          AS event_timestamp,
        DATE(TRY_CAST(event_timestamp AS TIMESTAMP))    AS txn_date,
        HOUR(TRY_CAST(event_timestamp AS TIMESTAMP))    AS txn_hour,
        DAYOFWEEK(TRY_CAST(event_timestamp AS TIMESTAMP)) AS txn_day_of_week,
        _ingested_at,
        now()                             AS _transformed_at,
        '{{ invocation_id }}'                           AS _dbt_run_id
    FROM deduplicated
    WHERE _row_num = 1
      AND amount > 0
      AND TRY_CAST(event_timestamp AS TIMESTAMP) IS NOT NULL
)

SELECT * FROM normalized
