{{
    config(
        materialized='incremental',
        unique_key='claim_id',
        incremental_strategy='merge',
        partition_by={'field': 'service_from_date', 'data_type': 'date', 'granularity': 'month'},
        tags=['silver', 'cms', 'claims']
    )
}}

WITH raw AS (
    SELECT *
    FROM {{ source('bronze', 'cms_claims') }}
    {% if is_incremental() %}
        WHERE _ingested_at > (SELECT MAX(_ingested_at) FROM {{ this }})
    {% endif %}
),

deduplicated AS (
    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY claim_id
            ORDER BY _ingested_at DESC
        ) AS _row_num
    FROM raw
    WHERE claim_id IS NOT NULL
      AND member_id IS NOT NULL
),

cleaned AS (
    SELECT
        claim_id,
        member_id,
        claim_type,
        billing_npi,
        rendering_npi,
        TRY_CAST(service_from_date AS DATE)                     AS service_from_date,
        TRY_CAST(service_to_date AS DATE)                       AS service_to_date,
        diagnosis_codes,
        principal_diagnosis,
        procedure_codes,
        revenue_code,
        ROUND(COALESCE(billed_amount, 0.0), 2)                  AS billed_amount,
        ROUND(COALESCE(allowed_amount, 0.0), 2)                 AS allowed_amount,
        ROUND(COALESCE(paid_amount, 0.0), 2)                    AS paid_amount,
        ROUND(COALESCE(coinsurance_amount, 0.0), 2)             AS coinsurance_amount,
        ROUND(COALESCE(deductible_amount, 0.0), 2)              AS deductible_amount,
        place_of_service,
        LOWER(claim_status)                                     AS claim_status,
        payer_id,
        plan_id,
        drg_code,
        LOWER(lob)                                              AS lob,
        TRY_CAST(event_timestamp AS TIMESTAMP)                  AS event_timestamp,
        _ingested_at,
        now()                                     AS _transformed_at,
        '{{ invocation_id }}'                                   AS _dbt_run_id
    FROM deduplicated
    WHERE _row_num = 1
      AND billed_amount >= 0
      AND TRY_CAST(service_from_date AS DATE) IS NOT NULL
      AND TRY_CAST(service_from_date AS DATE) >= '2020-01-01'
      AND TRY_CAST(service_from_date AS DATE) <= CURRENT_DATE()
)

SELECT * FROM cleaned
