-- Ensure all 7 primary dimensions contain reserved surrogate key 0 (Missing / N/A / Out-of-Range).
SELECT 'dim_date' AS dim_name WHERE NOT EXISTS (SELECT 1 FROM {{ ref('dim_date') }} WHERE date_key = 0)
UNION ALL
SELECT 'dim_time' WHERE NOT EXISTS (SELECT 1 FROM {{ ref('dim_time') }} WHERE time_key = 0)
UNION ALL
SELECT 'dim_location' WHERE NOT EXISTS (SELECT 1 FROM {{ ref('dim_location') }} WHERE location_key = 0)
UNION ALL
SELECT 'dim_vendor' WHERE NOT EXISTS (SELECT 1 FROM {{ ref('dim_vendor') }} WHERE vendor_key = 0)
UNION ALL
SELECT 'dim_rate_code' WHERE NOT EXISTS (SELECT 1 FROM {{ ref('dim_rate_code') }} WHERE rate_code_key = 0)
UNION ALL
SELECT 'dim_payment_type' WHERE NOT EXISTS (SELECT 1 FROM {{ ref('dim_payment_type') }} WHERE payment_type_key = 0)
UNION ALL
SELECT 'dim_trip_profile' WHERE NOT EXISTS (SELECT 1 FROM {{ ref('dim_trip_profile') }} WHERE trip_profile_key = 0)
