-- DQ15 boundary check: total_amount_ex_cbd = total_amount - COALESCE(cbd_congestion_fee, 0)
-- with strict NULL propagation in both directions.
SELECT trip_key
FROM {{ ref('fact_taxi_trip') }}
WHERE (total_amount IS NULL AND total_amount_ex_cbd IS NOT NULL)
   OR (total_amount IS NOT NULL AND total_amount_ex_cbd IS NULL)
   OR (
       total_amount IS NOT NULL
       AND ABS(
           total_amount_ex_cbd
           - (total_amount - COALESCE(cbd_congestion_fee, CAST(0 AS DECIMAL(18, 2))))
       ) >= 0.01
   )
