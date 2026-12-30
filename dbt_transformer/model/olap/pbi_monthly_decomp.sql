{{ config(materialized='table', schema='olap') }}

SELECT
    dp.year_month,
    f.rate_code_key,
    CAST(MAX(dp.days_in_month) AS TINYINT) AS days_in_month,
    CAST(SUM(f.recorded_trip_count) AS BIGINT) AS recorded_trip_count,
    CAST(SUM(f.valid_trip_count) AS BIGINT) AS valid_trip_count,
    CAST(SUM(f.revenue_eligible_count) AS BIGINT) AS revenue_eligible_count,
    CAST(SUM(f.passenger_eligible_count) AS BIGINT) AS passenger_eligible_count,
    CAST(SUM(f.is_flex_fare) AS BIGINT) AS flex_fare_trip_count,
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
    -- All fee/residual decomposition sums scoped strictly to revenue_eligible_count = 1 (AR-A3).
    CAST(
        COALESCE(
            SUM(CASE WHEN f.revenue_eligible_count = 1 THEN COALESCE(f.fare_amount, 0) ELSE 0 END),
            0
        ) AS DECIMAL(18, 2)
    ) AS fare_amount_sum,
    CAST(
        COALESCE(
            SUM(CASE WHEN f.revenue_eligible_count = 1 THEN COALESCE(f.extra, 0) ELSE 0 END),
            0
        ) AS DECIMAL(18, 2)
    ) AS extra_sum,
    CAST(
        COALESCE(
            SUM(CASE WHEN f.revenue_eligible_count = 1 THEN COALESCE(f.mta_tax, 0) ELSE 0 END),
            0
        ) AS DECIMAL(18, 2)
    ) AS mta_tax_sum,
    CAST(
        COALESCE(
            SUM(CASE WHEN f.revenue_eligible_count = 1 THEN COALESCE(f.tip_amount, 0) ELSE 0 END),
            0
        ) AS DECIMAL(18, 2)
    ) AS tip_amount_sum,
    CAST(
        COALESCE(
            SUM(CASE WHEN f.revenue_eligible_count = 1 THEN COALESCE(f.tolls_amount, 0) ELSE 0 END),
            0
        ) AS DECIMAL(18, 2)
    ) AS tolls_amount_sum,
    CAST(
        COALESCE(
            SUM(
                CASE
                    WHEN f.revenue_eligible_count = 1 THEN COALESCE(f.improvement_surcharge, 0)
                    ELSE 0
                END
            ),
            0
        ) AS DECIMAL(18, 2)
    ) AS improvement_surcharge_sum,
    CAST(
        COALESCE(
            SUM(
                CASE
                    WHEN f.revenue_eligible_count = 1 THEN COALESCE(f.congestion_surcharge, 0)
                    ELSE 0
                END
            ),
            0
        ) AS DECIMAL(18, 2)
    ) AS congestion_surcharge_sum,
    CAST(
        COALESCE(
            SUM(CASE WHEN f.revenue_eligible_count = 1 THEN COALESCE(f.airport_fee, 0) ELSE 0 END),
            0
        ) AS DECIMAL(18, 2)
    ) AS airport_fee_sum,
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
    CAST(
        COALESCE(
            SUM(
                CASE
                    WHEN f.revenue_eligible_count = 1 THEN COALESCE(f.amount_residual_known, 0)
                    ELSE 0
                END
            ),
            0
        ) AS DECIMAL(18, 2)
    ) AS amount_residual_known_sum
FROM {{ ref('fact_taxi_trip') }} f
INNER JOIN {{ ref('dim_date') }} dp
    ON dp.date_key = f.pickup_date_key
GROUP BY dp.year_month, f.rate_code_key
ORDER BY dp.year_month, f.rate_code_key
