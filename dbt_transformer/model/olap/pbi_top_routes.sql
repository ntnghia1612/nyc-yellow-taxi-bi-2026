{{ config(materialized='table', schema='olap') }}

SELECT
    dp.year_month,
    f.pickup_location_key,
    f.dropoff_location_key,
    CAST(f.pickup_location_key = f.dropoff_location_key AS BOOLEAN) AS is_self_loop,
    CAST(
        f.pickup_location_key IN (0, 264, 265) OR f.dropoff_location_key IN (0, 264, 265)
        AS BOOLEAN
    ) AS has_unmapped_zone,
    CAST(SUM(f.valid_trip_count) AS BIGINT) AS valid_trip_count,
    CAST(SUM(f.recorded_trip_count) AS BIGINT) AS recorded_trip_count,
    CAST(
        COALESCE(SUM(CASE WHEN f.revenue_eligible_count = 1 THEN f.total_amount ELSE 0 END), 0)
        AS DECIMAL(18, 2)
    ) AS revenue_eligible_total
FROM {{ ref('fact_taxi_trip') }} f
INNER JOIN {{ ref('dim_date') }} dp
    ON dp.date_key = f.pickup_date_key
GROUP BY dp.year_month, f.pickup_location_key, f.dropoff_location_key
