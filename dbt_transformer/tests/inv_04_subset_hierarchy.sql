-- INV-04: KPI subset hierarchy in dds.fact_taxi_trip.
SELECT trip_key
FROM {{ ref('fact_taxi_trip') }}
WHERE valid_trip_count > recorded_trip_count
   OR passenger_eligible_count > valid_trip_count
   OR speed_eligible_count > valid_trip_count
   OR tip_eligible_count > valid_trip_count
