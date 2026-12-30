-- SCD2 check: at most one active row (dbt_valid_to IS NULL) per LocationID in snap_taxi_zone.
SELECT LocationID, COUNT(*) AS active_rows
FROM {{ ref('snap_taxi_zone') }}
WHERE dbt_valid_to IS NULL
GROUP BY LocationID
HAVING COUNT(*) != 1
