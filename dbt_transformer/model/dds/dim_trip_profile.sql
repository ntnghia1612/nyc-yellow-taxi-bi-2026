{{ config(materialized='table', schema='dds') }}

WITH pax AS (
    SELECT * FROM (VALUES
        (1, 'Solo (1)'),
        (2, 'Group 2-4'),
        (3, 'Group 5+'),
        (4, 'Unknown / Invalid')
    ) AS t(pax_idx, passenger_group)
),
dist AS (
    SELECT * FROM (VALUES
        (1, 'Invalid (<= 0 mi)'),
        (2, 'Short (0-2 mi)'),
        (3, 'Medium (2-5 mi)'),
        (4, 'Long (5-10 mi)'),
        (5, 'Very Long (10-100 mi)'),
        (6, 'Outlier (> 100 mi)')
    ) AS t(dist_idx, distance_band)
),
saf AS (
    SELECT * FROM (VALUES
        (1, 'N'),
        (2, 'Y'),
        (3, 'Missing')
    ) AS t(saf_idx, store_and_fwd_flag)
),
missing_row AS (
    SELECT
        CAST(0 AS INTEGER) AS trip_profile_key,
        CAST('Missing' AS VARCHAR) AS passenger_group,
        CAST('Missing' AS VARCHAR) AS distance_band,
        CAST('Missing' AS VARCHAR) AS store_and_fwd_flag
),
combos AS (
    SELECT
        CAST((p.pax_idx - 1) * 18 + (d.dist_idx - 1) * 3 + s.saf_idx AS INTEGER)
            AS trip_profile_key,
        CAST(p.passenger_group AS VARCHAR) AS passenger_group,
        CAST(d.distance_band AS VARCHAR) AS distance_band,
        CAST(s.store_and_fwd_flag AS VARCHAR) AS store_and_fwd_flag
    FROM pax p
    CROSS JOIN dist d
    CROSS JOIN saf s
)
SELECT * FROM missing_row
UNION ALL
SELECT * FROM combos
ORDER BY trip_profile_key
