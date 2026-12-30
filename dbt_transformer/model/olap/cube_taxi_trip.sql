{{ config(materialized='table', schema='olap') }}

WITH base AS (
    SELECT
        dp.year_number,
        dp.quarter_number,
        dp.month_number,
        lp.borough_name,
        v.vendor_name,
        pt.payment_type_name,
        rc.rate_code_name,
        f.recorded_trip_count,
        f.valid_trip_count,
        f.revenue_eligible_count,
        f.passenger_eligible_count,
        f.passenger_count,
        f.total_amount,
        f.total_amount_ex_cbd,
        f.cbd_congestion_fee,
        f.is_negative_total
    FROM {{ ref('fact_taxi_trip') }} f
    INNER JOIN {{ ref('dim_date') }} dp
        ON dp.date_key = f.pickup_date_key
    INNER JOIN {{ ref('dim_location') }} lp
        ON lp.location_key = f.pickup_location_key
    INNER JOIN {{ ref('dim_vendor') }} v
        ON v.vendor_key = f.vendor_key
    INNER JOIN {{ ref('dim_payment_type') }} pt
        ON pt.payment_type_key = f.payment_type_key
    INNER JOIN {{ ref('dim_rate_code') }} rc
        ON rc.rate_code_key = f.rate_code_key
)
SELECT
    CAST(
        CASE
            WHEN GROUPING(year_number) = 1 THEN 'All'
            WHEN GROUPING(quarter_number) = 1 THEN 'Year'
            WHEN GROUPING(month_number) = 1 THEN 'Quarter'
            ELSE 'Month'
        END AS VARCHAR
    ) AS date_level,
    CAST(
        GROUPING_ID(
            year_number,
            quarter_number,
            month_number,
            borough_name,
            vendor_name,
            payment_type_name,
            rate_code_name
        ) AS INTEGER
    ) AS grouping_id,
    CASE WHEN GROUPING(year_number) = 1 THEN NULL ELSE year_number END AS year_number,
    CASE WHEN GROUPING(quarter_number) = 1 THEN NULL ELSE quarter_number END AS quarter_number,
    CASE WHEN GROUPING(month_number) = 1 THEN NULL ELSE month_number END AS month_number,
    CASE WHEN GROUPING(borough_name) = 1 THEN 'ALL' ELSE borough_name END AS borough_name,
    CASE WHEN GROUPING(vendor_name) = 1 THEN 'ALL' ELSE vendor_name END AS vendor_name,
    CASE
        WHEN GROUPING(payment_type_name) = 1 THEN 'ALL'
        ELSE payment_type_name
    END AS payment_type_name,
    CASE WHEN GROUPING(rate_code_name) = 1 THEN 'ALL' ELSE rate_code_name END AS rate_code_name,
    CAST(SUM(recorded_trip_count) AS BIGINT) AS recorded_trip_count,
    CAST(SUM(valid_trip_count) AS BIGINT) AS valid_trip_count,
    CAST(SUM(revenue_eligible_count) AS BIGINT) AS revenue_eligible_count,
    CAST(
        COALESCE(SUM(CASE WHEN passenger_eligible_count = 1 THEN passenger_count ELSE 0 END), 0)
        AS BIGINT
    ) AS passenger_eligible_sum,
    CAST(SUM(passenger_eligible_count) AS BIGINT) AS passenger_eligible_count,
    CAST(
        COALESCE(
            SUM(CASE WHEN revenue_eligible_count = 1 THEN total_amount ELSE 0 END),
            0
        ) AS DECIMAL(18, 2)
    ) AS revenue_eligible_total,
    CAST(
        COALESCE(
            SUM(CASE WHEN revenue_eligible_count = 1 THEN total_amount_ex_cbd ELSE 0 END),
            0
        ) AS DECIMAL(18, 2)
    ) AS revenue_ex_cbd_total,
    CAST(
        COALESCE(SUM(COALESCE(total_amount, 0)), 0) AS DECIMAL(18, 2)
    ) AS recorded_gross_total,
    CAST(
        COALESCE(
            SUM(CASE WHEN is_negative_total = 1 THEN total_amount ELSE 0 END),
            0
        ) AS DECIMAL(18, 2)
    ) AS negative_total_sum,
    CAST(
        COALESCE(
            SUM(
                CASE
                    WHEN revenue_eligible_count = 1 THEN COALESCE(cbd_congestion_fee, 0)
                    ELSE 0
                END
            ),
            0
        ) AS DECIMAL(18, 2)
    ) AS cbd_congestion_fee_sum
FROM base
GROUP BY
    ROLLUP(year_number, quarter_number, month_number),
    CUBE(borough_name, vendor_name, payment_type_name, rate_code_name)
