-- Phase 4 note: dropoff_date_key joins dim_date without filtering is_analysis_window, so
-- cross-boundary drop-offs emit '2026-01' (771) and 'Missing' (3) drop-off events.
-- Handle explicitly on Phase 4 year_month slicers/footnotes.
{{ config(materialized='table', schema='olap') }}

WITH pickup_events AS (
    SELECT
        CAST('pickup' AS VARCHAR) AS event_type,
        dp.year_month,
        dp.day_of_week,
        CAST(tp.hour_number AS TINYINT) AS hour_number,
        tp.time_period,
        CAST(SUM(f.pickup_eligible_count) AS BIGINT) AS trip_event_count,
        CAST(
            COALESCE(SUM(CASE WHEN f.revenue_eligible_count = 1 THEN f.total_amount ELSE 0 END), 0)
            AS DECIMAL(18, 2)
        ) AS revenue_eligible_total,
        CAST(
            COALESCE(
                SUM(CASE WHEN f.revenue_eligible_count = 1 THEN f.total_amount_ex_cbd ELSE 0 END),
                0
            ) AS DECIMAL(18, 2)
        ) AS revenue_ex_cbd_total,
        CAST(SUM(f.revenue_eligible_count) AS BIGINT) AS revenue_eligible_count,
        CAST(
            COALESCE(
                SUM(CASE WHEN f.speed_eligible_count = 1 THEN f.trip_distance ELSE 0.0 END),
                0.0
            ) AS DOUBLE
        ) AS trip_distance_speed_sum,
        CAST(
            COALESCE(
                SUM(CASE WHEN f.speed_eligible_count = 1 THEN f.trip_duration_sec ELSE 0.0 END),
                0.0
            ) AS DOUBLE
        ) AS trip_duration_sec_speed_sum,
        CAST(SUM(f.speed_eligible_count) AS BIGINT) AS speed_eligible_count
    FROM {{ ref('fact_taxi_trip') }} f
    INNER JOIN {{ ref('dim_date') }} dp
        ON dp.date_key = f.pickup_date_key
    INNER JOIN {{ ref('dim_time') }} tp
        ON tp.time_key = f.pickup_time_key
    GROUP BY dp.year_month, dp.day_of_week, tp.hour_number, tp.time_period
),
dropoff_events AS (
    -- Drop-off performance columns stay explicitly NULL to prevent double-counting (AR-B4/AR-A5b).
    SELECT
        CAST('dropoff' AS VARCHAR) AS event_type,
        dd.year_month,
        dd.day_of_week,
        CAST(td.hour_number AS TINYINT) AS hour_number,
        td.time_period,
        CAST(SUM(f.dropoff_eligible_count) AS BIGINT) AS trip_event_count,
        CAST(NULL AS DECIMAL(18, 2)) AS revenue_eligible_total,
        CAST(NULL AS DECIMAL(18, 2)) AS revenue_ex_cbd_total,
        CAST(NULL AS BIGINT) AS revenue_eligible_count,
        CAST(NULL AS DOUBLE) AS trip_distance_speed_sum,
        CAST(NULL AS DOUBLE) AS trip_duration_sec_speed_sum,
        CAST(NULL AS BIGINT) AS speed_eligible_count
    FROM {{ ref('fact_taxi_trip') }} f
    INNER JOIN {{ ref('dim_date') }} dd
        ON dd.date_key = f.dropoff_date_key
    INNER JOIN {{ ref('dim_time') }} td
        ON td.time_key = f.dropoff_time_key
    WHERE f.dropoff_eligible_count = 1
    GROUP BY dd.year_month, dd.day_of_week, td.hour_number, td.time_period
)
SELECT * FROM pickup_events
UNION ALL
SELECT * FROM dropoff_events
