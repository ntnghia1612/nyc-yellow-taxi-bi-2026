{{ config(materialized='table', schema='dds') }}

WITH missing_row AS (
    SELECT
        CAST(0 AS INTEGER) AS location_key,
        CAST(NULL AS INTEGER) AS location_id,
        CAST('Missing' AS VARCHAR) AS location_group,
        CAST('Missing' AS VARCHAR) AS borough_name,
        CAST('Missing' AS VARCHAR) AS zone_name,
        CAST('Missing' AS VARCHAR) AS service_zone,
        CAST(false AS BOOLEAN) AS is_airport,
        CAST(false AS BOOLEAN) AS has_geometry
),
zones AS (
    SELECT
        CAST(z.LocationID AS INTEGER) AS location_key,
        CAST(z.LocationID AS INTEGER) AS location_id,
        CAST(
            CASE
                WHEN z.Borough IN ('Manhattan', 'Queens', 'Brooklyn', 'Bronx', 'Staten Island')
                    THEN z.Borough
                WHEN z.Borough = 'EWR' THEN 'EWR'
                WHEN z.Borough = 'Unknown' THEN 'Unknown'
                WHEN z.Borough = 'N/A' THEN 'Outside NYC'
                ELSE z.Borough
            END AS VARCHAR
        ) AS location_group,
        CAST(z.Borough AS VARCHAR) AS borough_name,
        CAST(z.Zone AS VARCHAR) AS zone_name,
        CAST(z.service_zone AS VARCHAR) AS service_zone,
        -- Always identify airports by LocationID (Newark ID 1 has service_zone='EWR', DQ14).
        CAST(z.LocationID IN (1, 132, 138) AS BOOLEAN) AS is_airport,
        CAST(s.LocationID IS NOT NULL AS BOOLEAN) AS has_geometry
    FROM {{ source('stage', 'taxi_zone') }} z
    LEFT JOIN {{ source('stage', 'taxi_zone_shape') }} s
        ON s.LocationID = z.LocationID
)
SELECT * FROM missing_row
UNION ALL
SELECT * FROM zones
ORDER BY location_key
