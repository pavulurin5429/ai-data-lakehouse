{{
    config(
        materialized='incremental',
        unique_key=['device_id', 'sensor_type', 'event_date', 'event_hour'],
        incremental_strategy='merge',
        partition_by={'field': 'event_date', 'data_type': 'date', 'granularity': 'day'},
        tags=['gold', 'supply_chain', 'kpis']
    )
}}

WITH readings AS (
    SELECT *
    FROM {{ ref('supply_chain_cleaned') }}
    {% if is_incremental() %}
        WHERE event_date >= (SELECT MAX(event_date) - INTERVAL 1 DAY FROM {{ this }})
    {% endif %}
),

hourly_device_kpis AS (
    SELECT
        device_id,
        device_category,
        sensor_type,
        unit,
        warehouse_id,
        event_date,
        event_hour,
        COUNT(*)                                                        AS reading_count,
        AVG(reading)                                                    AS avg_reading,
        MIN(reading)                                                    AS min_reading,
        MAX(reading)                                                    AS max_reading,
        STDDEV(reading)                                                 AS stddev_reading,
        PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY reading)           AS median_reading,
        PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY reading)          AS p95_reading,
        SUM(CASE WHEN is_anomaly = TRUE THEN 1 ELSE 0 END)             AS anomaly_count,
        ROUND(
            SUM(CASE WHEN is_anomaly = TRUE THEN 1 ELSE 0 END) * 100.0 / COUNT(*),
            2
        )                                                               AS anomaly_rate_pct,
        AVG(battery_pct)                                                AS avg_battery_pct,
        MIN(battery_pct)                                                AS min_battery_pct,
        AVG(signal_strength_dbm)                                        AS avg_signal_dbm,
        COUNT(DISTINCT firmware_version)                               AS distinct_firmware_versions,
        MAX(sequence_number) - MIN(sequence_number) + 1                AS expected_readings,
        COUNT(*)                                                        AS actual_readings,
        ROUND(
            COUNT(*) * 100.0 / NULLIF(MAX(sequence_number) - MIN(sequence_number) + 1, 0),
            2
        )                                                               AS data_completeness_pct,
        now()                                             AS _gold_loaded_at
    FROM readings
    GROUP BY device_id, device_category, sensor_type, unit, warehouse_id, event_date, event_hour
)

SELECT * FROM hourly_device_kpis
