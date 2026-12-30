-- INV-03 (DQ13): Source "Unknown" codes (RatecodeID=99, payment_type=5, LocationID=264)
-- must retain dedicated dimension keys and NEVER collapse into surrogate key 0, while
-- NULL/missing source codes MUST map to surrogate key 0 across ALL months (stage.yellow_trip).
SELECT 'rate_code_99' AS check_name, f.trip_key
FROM {{ ref('fact_taxi_trip') }} f
INNER JOIN {{ source('stage', 'yellow_trip') }} s
    ON s.source_file_id = f.source_file_id
   AND s.source_row_number = f.source_row_number
WHERE s.RatecodeID = 99 AND f.rate_code_key != 7
UNION ALL
SELECT 'payment_type_5', f.trip_key
FROM {{ ref('fact_taxi_trip') }} f
INNER JOIN {{ source('stage', 'yellow_trip') }} s
    ON s.source_file_id = f.source_file_id
   AND s.source_row_number = f.source_row_number
WHERE s.payment_type = 5 AND f.payment_type_key != 6
UNION ALL
SELECT 'pu_location_264', f.trip_key
FROM {{ ref('fact_taxi_trip') }} f
INNER JOIN {{ source('stage', 'yellow_trip') }} s
    ON s.source_file_id = f.source_file_id
   AND s.source_row_number = f.source_row_number
WHERE s.PULocationID = 264 AND f.pickup_location_key != 264
UNION ALL
SELECT 'do_location_264', f.trip_key
FROM {{ ref('fact_taxi_trip') }} f
INNER JOIN {{ source('stage', 'yellow_trip') }} s
    ON s.source_file_id = f.source_file_id
   AND s.source_row_number = f.source_row_number
WHERE s.DOLocationID = 264 AND f.dropoff_location_key != 264
UNION ALL
-- Converse: NULL/missing source values must map strictly to surrogate key 0.
SELECT 'rate_code_null_not_zero', f.trip_key
FROM {{ ref('fact_taxi_trip') }} f
INNER JOIN {{ source('stage', 'yellow_trip') }} s
    ON s.source_file_id = f.source_file_id
   AND s.source_row_number = f.source_row_number
WHERE s.RatecodeID IS NULL AND f.rate_code_key != 0
UNION ALL
SELECT 'payment_type_null_not_zero', f.trip_key
FROM {{ ref('fact_taxi_trip') }} f
INNER JOIN {{ source('stage', 'yellow_trip') }} s
    ON s.source_file_id = f.source_file_id
   AND s.source_row_number = f.source_row_number
WHERE s.payment_type IS NULL AND f.payment_type_key != 0
UNION ALL
SELECT 'pu_location_null_not_zero', f.trip_key
FROM {{ ref('fact_taxi_trip') }} f
INNER JOIN {{ source('stage', 'yellow_trip') }} s
    ON s.source_file_id = f.source_file_id
   AND s.source_row_number = f.source_row_number
WHERE s.PULocationID IS NULL AND f.pickup_location_key != 0
UNION ALL
SELECT 'do_location_null_not_zero', f.trip_key
FROM {{ ref('fact_taxi_trip') }} f
INNER JOIN {{ source('stage', 'yellow_trip') }} s
    ON s.source_file_id = f.source_file_id
   AND s.source_row_number = f.source_row_number
WHERE s.DOLocationID IS NULL AND f.dropoff_location_key != 0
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
