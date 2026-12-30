-- Phase 4 reminder: is_low_sample_tip / is_low_sample_speed reflect year_month x rate_code_key
-- grain only. DAX measures MUST recompute n < 100 dynamically across multi-month selections.
{{ config(materialized='table', schema='olap') }}

SELECT
    dp.year_month,
    f.rate_code_key,
    CAST(SUM(f.valid_trip_count) AS BIGINT) AS valid_trip_count,
    CAST(SUM(f.tip_eligible_count) AS BIGINT) AS tip_eligible_count,
    CAST(
        COALESCE(SUM(CASE WHEN f.tip_eligible_count = 1 THEN f.tip_amount ELSE 0 END), 0)
        AS DECIMAL(18, 2)
    ) AS tip_amount_eligible_sum,
    CAST(
        COALESCE(SUM(CASE WHEN f.tip_eligible_count = 1 THEN f.fare_amount ELSE 0 END), 0)
        AS DECIMAL(18, 2)
    ) AS fare_amount_tip_eligible_sum,
    CAST(
        COALESCE(SUM(CASE WHEN f.tip_eligible_count = 1 THEN f.trip_tip_pct ELSE 0 END), 0)
        AS DECIMAL(18, 4)
    ) AS trip_tip_pct_sum,
    CAST(SUM(f.speed_eligible_count) AS BIGINT) AS speed_eligible_count,
    CAST(
        COALESCE(SUM(CASE WHEN f.speed_eligible_count = 1 THEN f.trip_distance ELSE 0.0 END), 0.0)
        AS DOUBLE
    ) AS trip_distance_speed_sum,
    CAST(
        COALESCE(
            SUM(CASE WHEN f.speed_eligible_count = 1 THEN f.trip_duration_sec ELSE 0.0 END),
            0.0
        ) AS DOUBLE
    ) AS trip_duration_sec_speed_sum,
    CAST(
        COALESCE(SUM(CASE WHEN f.speed_eligible_count = 1 THEN f.avg_speed_mph ELSE 0.0 END), 0.0)
        AS DOUBLE
    ) AS avg_speed_mph_sum,
    CAST(SUM(f.tip_eligible_count) < 100 AS BOOLEAN) AS is_low_sample_tip,
    CAST(SUM(f.speed_eligible_count) < 100 AS BOOLEAN) AS is_low_sample_speed
FROM {{ ref('fact_taxi_trip') }} f
INNER JOIN {{ ref('dim_date') }} dp
    ON dp.date_key = f.pickup_date_key
GROUP BY dp.year_month, f.rate_code_key
ORDER BY dp.year_month, f.rate_code_key
