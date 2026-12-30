{{ config(materialized='table', schema='olap') }}

SELECT
    dp.year_month,
    f.vendor_key,
    f.payment_type_key,
    lp.borough_name,
    f.primary_dq_reason,
    f.is_invalid_trip,
    CAST(SUM(f.recorded_trip_count) AS BIGINT) AS recorded_trip_count,
    CAST(SUM(CASE WHEN f.quality_issue_count > 0 THEN 1 ELSE 0 END) AS BIGINT)
        AS flagged_trip_count,
    CAST(SUM(CASE WHEN f.quality_issue_count = 1 THEN 1 ELSE 0 END) AS BIGINT) AS issue_count_1,
    CAST(SUM(CASE WHEN f.quality_issue_count >= 2 THEN 1 ELSE 0 END) AS BIGINT)
        AS issue_count_2plus,
    CAST(
        SUM(
            CASE
                WHEN f.amount_residual_known IS NOT NULL AND ABS(f.amount_residual_known) > 0.01
                    THEN 1
                ELSE 0
            END
        ) AS BIGINT
    ) AS known_inconsistent_count,
    CAST(SUM(CASE WHEN f.is_total_inconsistent = 1 THEN 1 ELSE 0 END) AS BIGINT)
        AS strict_inconsistent_count,
    CAST(SUM(CASE WHEN f.is_total_inconsistent IS NULL THEN 1 ELSE 0 END) AS BIGINT)
        AS strict_null_count,
    CAST(
        SUM(
            CASE
                WHEN f.is_flex_fare = 1
                 AND f.amount_residual_known IS NOT NULL
                 AND ABS(f.amount_residual_known - CAST(2.50 AS DECIMAL(18, 2))) <= 0.01
                    THEN 1
                ELSE 0
            END
        ) AS BIGINT
    ) AS flex_diff_2_50_count,
    CAST(COALESCE(SUM(COALESCE(f.amount_residual_known, 0)), 0) AS DECIMAL(18, 2))
        AS residual_known_sum,
    CAST(COALESCE(SUM(ABS(COALESCE(f.amount_residual_known, 0))), 0) AS DECIMAL(18, 2))
        AS residual_known_abs_sum,
    CAST(
        COALESCE(SUM(CASE WHEN f.is_negative_total = 1 THEN f.total_amount ELSE 0 END), 0)
        AS DECIMAL(18, 2)
    ) AS negative_total_sum
FROM {{ ref('fact_taxi_trip') }} f
INNER JOIN {{ ref('dim_date') }} dp
    ON dp.date_key = f.pickup_date_key
INNER JOIN {{ ref('dim_location') }} lp
    ON lp.location_key = f.pickup_location_key
GROUP BY
    dp.year_month,
    f.vendor_key,
    f.payment_type_key,
    lp.borough_name,
    f.primary_dq_reason,
    f.is_invalid_trip
