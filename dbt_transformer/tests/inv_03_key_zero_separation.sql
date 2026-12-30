-- INV-03 (DQ13): Source "Unknown" codes (RatecodeID=99, payment_type=5, LocationID=264)
-- must retain dedicated dimension keys and NEVER collapse into surrogate key 0.
SELECT 'rate_code_99' AS check_name, f.trip_key
FROM {{ ref('fact_taxi_trip') }} f
INNER JOIN {{ source('stage', 'clean_trip') }} c
    ON c.trip_key = f.trip_key
WHERE c.RatecodeID = 99 AND f.rate_code_key != 7
UNION ALL
SELECT 'payment_type_5', f.trip_key
FROM {{ ref('fact_taxi_trip') }} f
INNER JOIN {{ source('stage', 'clean_trip') }} c
    ON c.trip_key = f.trip_key
WHERE c.payment_type = 5 AND f.payment_type_key != 6
UNION ALL
SELECT 'pu_location_264', f.trip_key
FROM {{ ref('fact_taxi_trip') }} f
INNER JOIN {{ source('stage', 'clean_trip') }} c
    ON c.trip_key = f.trip_key
WHERE c.PULocationID = 264 AND f.pickup_location_key != 264
UNION ALL
SELECT 'do_location_264', f.trip_key
FROM {{ ref('fact_taxi_trip') }} f
INNER JOIN {{ source('stage', 'clean_trip') }} c
    ON c.trip_key = f.trip_key
WHERE c.DOLocationID = 264 AND f.dropoff_location_key != 264
UNION ALL
SELECT 'dim_rate_code_99_key', CAST(rate_code_key AS VARCHAR)
FROM {{ ref('dim_rate_code') }}
WHERE rate_code_id = 99 AND rate_code_key = 0
UNION ALL
SELECT 'dim_payment_5_key', CAST(payment_type_key AS VARCHAR)
FROM {{ ref('dim_payment_type') }}
WHERE payment_type_id = 5 AND payment_type_key = 0
UNION ALL
SELECT 'dim_location_264_key', CAST(location_key AS VARCHAR)
FROM {{ ref('dim_location') }}
WHERE location_id = 264 AND location_key = 0
