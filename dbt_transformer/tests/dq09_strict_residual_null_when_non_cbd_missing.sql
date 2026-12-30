-- DQ09 boundary check: amount_residual_strict and is_total_inconsistent must be NULL
-- whenever any non-CBD fare/tax/fee/surcharge column or total_amount is NULL.
SELECT trip_key
FROM {{ ref('fact_taxi_trip') }}
WHERE (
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
