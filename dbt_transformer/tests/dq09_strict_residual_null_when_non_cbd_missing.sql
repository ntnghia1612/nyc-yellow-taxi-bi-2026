-- DQ09 boundary check (both directions):
-- 1. amount_residual_strict and is_total_inconsistent must be NULL when any non-CBD fee or
--    total_amount is NULL.
-- 2. When all 8 non-CBD fees and total_amount are non-NULL, amount_residual_strict must be
--    non-NULL and is_total_inconsistent must match ABS(amount_residual_strict) > 0.01.
SELECT trip_key
FROM {{ ref('fact_taxi_trip') }}
WHERE (
    (
        fare_amount IS NULL
        OR extra IS NULL
        OR mta_tax IS NULL
        OR tip_amount IS NULL
        OR tolls_amount IS NULL
        OR improvement_surcharge IS NULL
        OR congestion_surcharge IS NULL
        OR airport_fee IS NULL
        OR total_amount IS NULL
    )
    AND (amount_residual_strict IS NOT NULL OR is_total_inconsistent IS NOT NULL)
)
OR (
    fare_amount IS NOT NULL
    AND extra IS NOT NULL
    AND mta_tax IS NOT NULL
    AND tip_amount IS NOT NULL
    AND tolls_amount IS NOT NULL
    AND improvement_surcharge IS NOT NULL
    AND congestion_surcharge IS NOT NULL
    AND airport_fee IS NOT NULL
    AND total_amount IS NOT NULL
    AND (
        amount_residual_strict IS NULL
        OR is_total_inconsistent IS DISTINCT FROM (
            CASE WHEN ABS(amount_residual_strict) > 0.01 THEN 1 ELSE 0 END
        )
    )
)
