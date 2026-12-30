-- INV-01: Row conservation (mutually exclusive DQ01 -> DQ03 partition) per source_file_id,
-- using FULL OUTER JOIN to catch orphan file IDs and asserting zero orphan duplicate_log rows.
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
),
all_ids AS (
    SELECT source_file_id FROM raw_cnt
    UNION
    SELECT source_file_id FROM fact_cnt
    UNION
    SELECT source_file_id FROM dup_cnt
    UNION
    SELECT source_file_id FROM oow_cnt
)
SELECT
    'file_count_mismatch' AS check_name,
    a.source_file_id,
    COALESCE(r.raw_rows, 0) AS raw_rows,
    COALESCE(f.fact_rows, 0) AS fact_rows,
    COALESCE(d.dup_rows, 0) AS dup_rows,
    COALESCE(o.oow_rows, 0) AS oow_rows
FROM all_ids a
FULL OUTER JOIN raw_cnt r ON r.source_file_id = a.source_file_id
FULL OUTER JOIN fact_cnt f ON f.source_file_id = a.source_file_id
FULL OUTER JOIN dup_cnt d ON d.source_file_id = a.source_file_id
FULL OUTER JOIN oow_cnt o ON o.source_file_id = a.source_file_id
WHERE COALESCE(r.raw_rows, 0)
    != COALESCE(f.fact_rows, 0) + COALESCE(d.dup_rows, 0) + COALESCE(o.oow_rows, 0)
UNION ALL
-- Assert every audit.duplicate_log row references an existing stage.yellow_trip row.
SELECT
    'orphan_duplicate_log' AS check_name,
    dl.source_file_id,
    0 AS raw_rows,
    0 AS fact_rows,
    1 AS dup_rows,
    0 AS oow_rows
FROM {{ source('audit', 'duplicate_log') }} dl
LEFT JOIN {{ source('stage', 'yellow_trip') }} s
    ON s.source_file_id = dl.source_file_id
   AND s.source_row_number = dl.source_row_number
WHERE s.source_row_number IS NULL
