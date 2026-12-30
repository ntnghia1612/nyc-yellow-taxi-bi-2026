-- INV-02: Zero orphan foreign keys across all 10 FK columns in dds.fact_taxi_trip.
SELECT
    f.trip_key,
    'pickup_date_key' AS fk_col,
    f.pickup_date_key AS fk_val
FROM {{ ref('fact_taxi_trip') }} f
LEFT JOIN {{ ref('dim_date') }} d ON d.date_key = f.pickup_date_key
WHERE d.date_key IS NULL
UNION ALL
SELECT f.trip_key, 'dropoff_date_key', f.dropoff_date_key
FROM {{ ref('fact_taxi_trip') }} f
LEFT JOIN {{ ref('dim_date') }} d ON d.date_key = f.dropoff_date_key
WHERE d.date_key IS NULL
UNION ALL
SELECT f.trip_key, 'pickup_time_key', f.pickup_time_key
FROM {{ ref('fact_taxi_trip') }} f
LEFT JOIN {{ ref('dim_time') }} t ON t.time_key = f.pickup_time_key
WHERE t.time_key IS NULL
UNION ALL
SELECT f.trip_key, 'dropoff_time_key', f.dropoff_time_key
FROM {{ ref('fact_taxi_trip') }} f
LEFT JOIN {{ ref('dim_time') }} t ON t.time_key = f.dropoff_time_key
WHERE t.time_key IS NULL
UNION ALL
SELECT f.trip_key, 'pickup_location_key', f.pickup_location_key
FROM {{ ref('fact_taxi_trip') }} f
LEFT JOIN {{ ref('dim_location') }} l ON l.location_key = f.pickup_location_key
WHERE l.location_key IS NULL
UNION ALL
SELECT f.trip_key, 'dropoff_location_key', f.dropoff_location_key
FROM {{ ref('fact_taxi_trip') }} f
LEFT JOIN {{ ref('dim_location') }} l ON l.location_key = f.dropoff_location_key
WHERE l.location_key IS NULL
UNION ALL
SELECT f.trip_key, 'vendor_key', f.vendor_key
FROM {{ ref('fact_taxi_trip') }} f
LEFT JOIN {{ ref('dim_vendor') }} v ON v.vendor_key = f.vendor_key
WHERE v.vendor_key IS NULL
UNION ALL
SELECT f.trip_key, 'rate_code_key', f.rate_code_key
FROM {{ ref('fact_taxi_trip') }} f
LEFT JOIN {{ ref('dim_rate_code') }} r ON r.rate_code_key = f.rate_code_key
WHERE r.rate_code_key IS NULL
UNION ALL
SELECT f.trip_key, 'payment_type_key', f.payment_type_key
FROM {{ ref('fact_taxi_trip') }} f
LEFT JOIN {{ ref('dim_payment_type') }} p ON p.payment_type_key = f.payment_type_key
WHERE p.payment_type_key IS NULL
UNION ALL
SELECT f.trip_key, 'trip_profile_key', f.trip_profile_key
FROM {{ ref('fact_taxi_trip') }} f
LEFT JOIN {{ ref('dim_trip_profile') }} tp ON tp.trip_profile_key = f.trip_profile_key
WHERE tp.trip_profile_key IS NULL
