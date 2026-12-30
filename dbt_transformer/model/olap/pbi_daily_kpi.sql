{{ config(materialized='table', schema='olap') }}

SELECT
    f.pickup_date_key,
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
    CAST(COALESCE(SUM(COALESCE(f.total_amount, 0)), 0) AS DECIMAL(18, 2)) AS recorded_gross_total,
    CAST(
        COALESCE(SUM(CASE WHEN f.is_negative_total = 1 THEN f.total_amount ELSE 0 END), 0)
        AS DECIMAL(18, 2)
    ) AS negative_total_sum,
    CAST(
        COALESCE(
            SUM(
                CASE
                    WHEN f.revenue_eligible_count = 1 THEN COALESCE(f.cbd_congestion_fee, 0)
                    ELSE 0
                END
            ),
            0
        ) AS DECIMAL(18, 2)
    ) AS cbd_congestion_fee_sum,
    CAST(SUM(f.is_flex_fare) AS BIGINT) AS flex_fare_trip_count
FROM {{ ref('fact_taxi_trip') }} f
GROUP BY f.pickup_date_key
ORDER BY f.pickup_date_key
