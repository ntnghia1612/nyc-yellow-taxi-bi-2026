-- Phase 4 note: dropoff_date_key joins dim_date without filtering is_analysis_window, so
-- cross-boundary drop-offs from Dec 2025 trips emit '2026-01' (771) and 'Missing' (3) rows
-- with 0 pickups and $0 revenue. Handle explicitly on Phase 4 year_month slicers/footnotes.
{{ config(materialized='table', schema='olap') }}

WITH pickup_agg AS (
    SELECT
        dp.year_month,
        f.pickup_location_key AS location_key,
        CAST(SUM(f.pickup_eligible_count) AS BIGINT) AS pickup_eligible_count,
        CAST(SUM(f.valid_trip_count) AS BIGINT) AS valid_trip_count,
        CAST(SUM(f.is_invalid_trip) AS BIGINT) AS invalid_trip_count,
        CAST(
            COALESCE(
                SUM(CASE WHEN f.passenger_eligible_count = 1 THEN f.passenger_count ELSE 0 END),
                0
            ) AS BIGINT
        ) AS passenger_count_eligible_sum,
        CAST(SUM(f.passenger_eligible_count) AS BIGINT) AS passenger_eligible_count,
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
            COALESCE(SUM(CASE WHEN f.valid_trip_count = 1 THEN f.trip_distance ELSE 0.0 END), 0.0)
            AS DOUBLE
        ) AS trip_distance_valid_sum,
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
    INNER JOIN {{ ref('dim_date') }} dp
        ON dp.date_key = f.pickup_date_key
    GROUP BY dp.year_month, f.pickup_location_key
),
dropoff_agg AS (
    SELECT
        dd.year_month,
        f.dropoff_location_key AS location_key,
        CAST(SUM(f.dropoff_eligible_count) AS BIGINT) AS dropoff_eligible_count
    FROM {{ ref('fact_taxi_trip') }} f
    INNER JOIN {{ ref('dim_date') }} dd
        ON dd.date_key = f.dropoff_date_key
    WHERE f.dropoff_eligible_count = 1
    GROUP BY dd.year_month, f.dropoff_location_key
),
combined_keys AS (
    SELECT year_month, location_key FROM pickup_agg
    UNION
    SELECT year_month, location_key FROM dropoff_agg
)
SELECT
    k.year_month,
    k.location_key,
    CAST(COALESCE(l.has_geometry, false) AS BOOLEAN) AS has_geometry,
    CAST(COALESCE(p.pickup_eligible_count, 0) AS BIGINT) AS pickup_eligible_count,
    CAST(COALESCE(d.dropoff_eligible_count, 0) AS BIGINT) AS dropoff_eligible_count,
    CAST(COALESCE(p.valid_trip_count, 0) AS BIGINT) AS valid_trip_count,
    CAST(COALESCE(p.invalid_trip_count, 0) AS BIGINT) AS invalid_trip_count,
    CAST(COALESCE(p.passenger_count_eligible_sum, 0) AS BIGINT) AS passenger_count_eligible_sum,
    CAST(COALESCE(p.passenger_eligible_count, 0) AS BIGINT) AS passenger_eligible_count,
    CAST(COALESCE(p.revenue_eligible_total, 0) AS DECIMAL(18, 2)) AS revenue_eligible_total,
    CAST(COALESCE(p.revenue_ex_cbd_total, 0) AS DECIMAL(18, 2)) AS revenue_ex_cbd_total,
    CAST(COALESCE(p.revenue_eligible_count, 0) AS BIGINT) AS revenue_eligible_count,
    CAST(COALESCE(p.trip_distance_valid_sum, 0.0) AS DOUBLE) AS trip_distance_valid_sum,
    CAST(COALESCE(p.trip_distance_speed_sum, 0.0) AS DOUBLE) AS trip_distance_speed_sum,
    CAST(COALESCE(p.trip_duration_sec_speed_sum, 0.0) AS DOUBLE) AS trip_duration_sec_speed_sum,
    CAST(COALESCE(p.speed_eligible_count, 0) AS BIGINT) AS speed_eligible_count,
    CAST(COALESCE(p.tip_amount_eligible_sum, 0) AS DECIMAL(18, 2)) AS tip_amount_eligible_sum,
    CAST(COALESCE(p.fare_amount_tip_eligible_sum, 0) AS DECIMAL(18, 2))
        AS fare_amount_tip_eligible_sum,
    CAST(COALESCE(p.tip_eligible_count, 0) AS BIGINT) AS tip_eligible_count
FROM combined_keys k
LEFT JOIN pickup_agg p
    ON p.year_month = k.year_month AND p.location_key = k.location_key
LEFT JOIN dropoff_agg d
    ON d.year_month = k.year_month AND d.location_key = k.location_key
LEFT JOIN {{ ref('dim_location') }} l
    ON l.location_key = k.location_key
ORDER BY k.year_month, k.location_key
