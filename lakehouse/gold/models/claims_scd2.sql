{{
    config(
        materialized='incremental',
        unique_key=['claim_id', 'valid_from'],
        incremental_strategy='merge',
        tags=['gold', 'cms', 'scd2']
    )
}}

/*
  SCD Type 2 for CMS Claims.
  Tracks full history of every claim state change.
  Each row represents one version of a claim between valid_from and valid_to.
  is_current = TRUE for the latest version.
*/

WITH silver AS (
    SELECT * FROM {{ ref('claims_cleaned') }}
),

previous_version AS (
    {% if is_incremental() %}
    SELECT
        claim_id,
        claim_status,
        paid_amount,
        allowed_amount,
        _transformed_at AS prev_transformed_at,
        valid_from,
        valid_to,
        is_current
    FROM {{ this }}
    WHERE is_current = TRUE
    {% else %}
    SELECT
        NULL::VARCHAR AS claim_id,
        NULL::VARCHAR AS claim_status,
        NULL::DOUBLE  AS paid_amount,
        NULL::DOUBLE  AS allowed_amount,
        NULL::TIMESTAMP AS prev_transformed_at,
        NULL::TIMESTAMP AS valid_from,
        NULL::TIMESTAMP AS valid_to,
        NULL::BOOLEAN AS is_current
    WHERE 1=0
    {% endif %}
),

changed_records AS (
    SELECT s.*
    FROM silver s
    LEFT JOIN previous_version p ON s.claim_id = p.claim_id
    WHERE p.claim_id IS NULL
       OR s.claim_status  != p.claim_status
       OR s.paid_amount   != p.paid_amount
       OR s.allowed_amount != p.allowed_amount
),

-- Close out the old current record
expired_records AS (
    SELECT
        p.claim_id,
        p.valid_from,
        c._transformed_at - INTERVAL 1 SECOND  AS valid_to,
        FALSE                                   AS is_current
    FROM previous_version p
    INNER JOIN changed_records c ON p.claim_id = c.claim_id
    WHERE p.is_current = TRUE
),

-- Insert the new current record
new_records AS (
    SELECT
        c.claim_id,
        c.member_id,
        c.claim_type,
        c.billing_npi,
        c.rendering_npi,
        c.service_from_date,
        c.service_to_date,
        c.diagnosis_codes,
        c.principal_diagnosis,
        c.procedure_codes,
        c.revenue_code,
        c.billed_amount,
        c.allowed_amount,
        c.paid_amount,
        c.coinsurance_amount,
        c.deductible_amount,
        c.place_of_service,
        c.claim_status,
        c.payer_id,
        c.plan_id,
        c.drg_code,
        c.lob,
        c.event_timestamp,
        c._transformed_at       AS valid_from,
        CAST('9999-12-31' AS TIMESTAMP) AS valid_to,
        TRUE                    AS is_current,
        now()     AS _gold_loaded_at
    FROM changed_records c
)

SELECT * FROM new_records

{% if is_incremental() %}
UNION ALL
SELECT
    t.claim_id,
    t.member_id,
    t.claim_type,
    t.billing_npi,
    t.rendering_npi,
    t.service_from_date,
    t.service_to_date,
    t.diagnosis_codes,
    t.principal_diagnosis,
    t.procedure_codes,
    t.revenue_code,
    t.billed_amount,
    t.allowed_amount,
    t.paid_amount,
    t.coinsurance_amount,
    t.deductible_amount,
    t.place_of_service,
    t.claim_status,
    t.payer_id,
    t.plan_id,
    t.drg_code,
    t.lob,
    t.event_timestamp,
    t.valid_from,
    e.valid_to,
    e.is_current,
    now() AS _gold_loaded_at
FROM {{ this }} t
INNER JOIN expired_records e ON t.claim_id = e.claim_id AND t.valid_from = e.valid_from
{% endif %}
