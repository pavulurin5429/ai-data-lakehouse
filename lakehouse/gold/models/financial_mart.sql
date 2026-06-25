{{
    config(
        materialized='incremental',
        unique_key=['account_id', 'txn_date', 'merchant_category_code'],
        incremental_strategy='merge',
        partition_by={'field': 'txn_date', 'data_type': 'date', 'granularity': 'month'},
        tags=['gold', 'financial', 'mart']
    )
}}

WITH txns AS (
    SELECT *
    FROM {{ ref('transactions_normalized') }}
    {% if is_incremental() %}
        WHERE txn_date >= (SELECT MAX(txn_date) - INTERVAL 2 DAY FROM {{ this }})
    {% endif %}
),

daily_account_mcc_agg AS (
    SELECT
        account_id,
        txn_date,
        merchant_category_code,
        merchant_category_name,
        COUNT(*)                                                        AS txn_count,
        COUNT(CASE WHEN status = 'approved' THEN 1 END)                AS approved_count,
        COUNT(CASE WHEN status = 'declined' THEN 1 END)                AS declined_count,
        COUNT(CASE WHEN is_fraud_flag = TRUE THEN 1 END)               AS fraud_count,
        SUM(CASE WHEN status = 'approved' THEN amount_usd ELSE 0 END)  AS total_spend_usd,
        AVG(CASE WHEN status = 'approved' THEN amount_usd END)         AS avg_txn_usd,
        MAX(amount_usd)                                                 AS max_txn_usd,
        MIN(CASE WHEN status = 'approved' THEN amount_usd END)         AS min_txn_usd,
        PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY amount_usd)        AS median_txn_usd,
        COUNT(DISTINCT merchant_id)                                     AS unique_merchants,
        COUNT(DISTINCT DATE_TRUNC('hour', event_timestamp))            AS active_hours,
        COUNT(CASE WHEN is_online = TRUE THEN 1 END)                   AS online_txn_count,
        COUNT(CASE WHEN is_international = TRUE THEN 1 END)            AS intl_txn_count,
        COUNT(CASE WHEN is_recurring = TRUE THEN 1 END)                AS recurring_count,
        AVG(fraud_score)                                                AS avg_fraud_score,
        now()                                             AS _gold_loaded_at
    FROM txns
    GROUP BY account_id, txn_date, merchant_category_code, merchant_category_name
)

SELECT * FROM daily_account_mcc_agg
