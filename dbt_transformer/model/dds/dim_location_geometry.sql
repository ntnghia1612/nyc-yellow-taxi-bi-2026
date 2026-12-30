{{ config(materialized='table', schema='dds') }}

SELECT
    CAST(LocationID AS INTEGER) AS location_key,
    CAST(wkt_epsg4326 AS VARCHAR) AS wkt_epsg4326,
    CAST(geometry_type AS VARCHAR) AS geometry_type,
    CAST(centroid_lat AS DOUBLE) AS centroid_lat,
    CAST(centroid_lon AS DOUBLE) AS centroid_lon
FROM {{ source('stage', 'taxi_zone_shape') }}
ORDER BY location_key
