-- INV-01: Row conservation (mutually exclusive DQ01 -> DQ03 partition) per source_file_id.
WITH raw_cnt AS (
    SELECT source_file_id, COUNT(*) AS raw_rows
    FROM {{ source('stage', 'yellow_trip') }}
    GROUP BY source_file_id
),
dup_cnt AS (
    SELECT source_file_id, COUNT(*) AS dup_rows
    FROM {{ source('audit', 'duplicate_log') }}
    GROUP BY source_file_id
),
oow_cnt AS (
    SELECT s.source_file_id, COUNT(*) AS oow_rows
    FROM {{ source('stage', 'yellow_trip') }} s
    LEFT JOIN {{ source('audit', 'duplicate_log') }} dl
        ON dl.source_file_id = s.source_file_id
       AND dl.source_row_number = s.source_row_number
    WHERE dl.source_row_number IS NULL
      AND (
          s.tpep_pickup_datetime IS NULL
          OR s.tpep_pickup_datetime < TIMESTAMP '2024-01-01 00:00:00'
          OR s.tpep_pickup_datetime >= TIMESTAMP '2026-01-01 00:00:00'
      )
    GROUP BY s.source_file_id
),
fact_cnt AS (
    SELECT source_file_id, COUNT(*) AS fact_rows
    FROM {{ ref('fact_taxi_trip') }}
    GROUP BY source_file_id
)
SELECT
    r.source_file_id,
    r.raw_rows,
    COALESCE(f.fact_rows, 0) AS fact_rows,
    COALESCE(d.dup_rows, 0) AS dup_rows,
    COALESCE(o.oow_rows, 0) AS oow_rows
FROM raw_cnt r
LEFT JOIN fact_cnt f ON f.source_file_id = r.source_file_id
LEFT JOIN dup_cnt d ON d.source_file_id = r.source_file_id
LEFT JOIN oow_cnt o ON o.source_file_id = r.source_file_id
WHERE r.raw_rows != COALESCE(f.fact_rows, 0) + COALESCE(d.dup_rows, 0) + COALESCE(o.oow_rows, 0)
