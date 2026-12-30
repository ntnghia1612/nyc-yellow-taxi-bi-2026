-- INV-05 (DQ10): Speed > 80 mph excludes from speed_eligible, NOT from dropoff_eligible.
SELECT trip_key, avg_speed_mph, speed_eligible_count, dropoff_eligible_count
FROM {{ ref('fact_taxi_trip') }}
WHERE avg_speed_mph > 80
  AND dropoff_ts > pickup_ts
  AND dropoff_location_key BETWEEN 1 AND 265
  AND (speed_eligible_count != 0 OR dropoff_eligible_count != 1)
