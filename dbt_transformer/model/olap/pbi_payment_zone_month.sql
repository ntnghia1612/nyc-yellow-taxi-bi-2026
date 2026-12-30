{{ config(materialized='table', schema='olap') }}

SELECT
    dp.year_month,
    f.pickup_location_key,
    f.payment_type_key,
    CAST(SUM(f.recorded_trip_count) AS BIGINT) AS recorded_trip_count,
    CAST(SUM(f.valid_trip_count) AS BIGINT) AS valid_trip_count,
    CAST(SUM(f.revenue_eligible_count) AS BIGINT) AS revenue_eligible_count,
    CAST(
        COALESCE(SUM(CASE WHEN f.revenue_eligible_count = 1 THEN f.total_amount ELSE 0 END), 0)
        AS DECIMAL(18, 2)
    ) AS revenue_eligible_total,
    CAST(
        COALESCE(
            SUM(CASE WHEN f.revenue_eligible_count = 1 THEN f.total_amount_ex_cbd ELSE 0 END),
            0
        ) AS DECIMAL(18, 2)
    ) AS revenue_ex_cbd_total
FROM {{ ref('fact_taxi_trip') }} f
INNER JOIN {{ ref('dim_date') }} dp
    ON dp.date_key = f.pickup_date_key
GROUP BY dp.year_month, f.pickup_location_key, f.payment_type_key
