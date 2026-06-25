{{
    config(
        materialized='incremental',
        unique_key='event_id',
        incremental_strategy='merge',
        partition_by={'field': 'event_date', 'data_type': 'date', 'granularity': 'day'},
        tags=['silver', 'supply_chain', 'iot']
    )
}}

WITH raw AS (
    SELECT *
    FROM {{ source('bronze', 'supply_telemetry') }}
    {% if is_incremental() %}
        WHERE _ingested_at > (SELECT MAX(_ingested_at) FROM {{ this }})
    {% endif %}
),

deduplicated AS (
    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY event_id
            ORDER BY _ingested_at DESC
        ) AS _row_num
    FROM raw
    WHERE event_id IS NOT NULL
      AND device_id IS NOT NULL
),

cleaned AS (
    SELECT
        event_id,
        device_id,
        device_category,
        sensor_type,
        ROUND(reading, 6)                               AS reading,
        unit,
        COALESCE(is_anomaly, FALSE)                     AS is_anomaly,
        warehouse_id,
        vehicle_id,
        ROUND(latitude, 6)                              AS latitude,
        ROUND(longitude, 6)                             AS longitude,
        ROUND(altitude_m, 2)                            AS altitude_m,
        ROUND(battery_pct, 1)                           AS battery_pct,
        signal_strength_dbm,
        firmware_version,
        sequence_number,
        TRY_CAST(event_timestamp AS TIMESTAMP)          AS event_timestamp,
        DATE(TRY_CAST(event_timestamp AS TIMESTAMP))    AS event_date,
        HOUR(TRY_CAST(event_timestamp AS TIMESTAMP))    AS event_hour,
        _ingested_at,
        now()                             AS _transformed_at,
        '{{ invocation_id }}'                           AS _dbt_run_id
    FROM deduplicated
    WHERE _row_num = 1
      AND TRY_CAST(event_timestamp AS TIMESTAMP) IS NOT NULL
)

SELECT * FROM cleaned
