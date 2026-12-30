{{ config(materialized='table', schema='olap') }}

SELECT
    f.pickup_date_key,
    CAST(tp.hour_number AS TINYINT) AS hour_number,
    f.pickup_location_key,
    f.vendor_key,
    CAST(SUM(f.recorded_trip_count) AS BIGINT) AS recorded_trip_count,
    CAST(SUM(f.valid_trip_count) AS BIGINT) AS valid_trip_count,
    CAST(SUM(f.is_invalid_trip) AS BIGINT) AS invalid_trip_count,
    CAST(SUM(f.revenue_eligible_count) AS BIGINT) AS revenue_eligible_count,
    CAST(SUM(f.passenger_eligible_count) AS BIGINT) AS passenger_eligible_count,
    CAST(
        COALESCE(SUM(CASE WHEN f.passenger_eligible_count = 1 THEN f.passenger_count ELSE 0 END), 0)
        AS BIGINT
    ) AS passenger_count_eligible_sum,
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
    CAST(
        COALESCE(SUM(CASE WHEN f.valid_trip_count = 1 THEN f.trip_distance ELSE 0.0 END), 0.0)
        AS DOUBLE
    ) AS trip_distance_valid_sum,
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
    CAST(SUM(f.speed_eligible_count) AS BIGINT) AS speed_eligible_count,
    CAST(
        COALESCE(SUM(CASE WHEN f.tip_eligible_count = 1 THEN f.tip_amount ELSE 0 END), 0)
        AS DECIMAL(18, 2)
    ) AS tip_amount_eligible_sum,
    CAST(
        COALESCE(SUM(CASE WHEN f.tip_eligible_count = 1 THEN f.fare_amount ELSE 0 END), 0)
        AS DECIMAL(18, 2)
    ) AS fare_amount_tip_eligible_sum,
    CAST(SUM(f.tip_eligible_count) AS BIGINT) AS tip_eligible_count
FROM {{ ref('fact_taxi_trip') }} f
INNER JOIN {{ ref('dim_time') }} tp
    ON tp.time_key = f.pickup_time_key
GROUP BY f.pickup_date_key, tp.hour_number, f.pickup_location_key, f.vendor_key
