{{ config(materialized='table', schema='dds') }}

WITH missing_row AS (
    SELECT
        CAST(0 AS INTEGER) AS time_key,
        CAST(NULL AS SMALLINT) AS minute_of_day,
        CAST(NULL AS TINYINT) AS hour_number,
        CAST(NULL AS TINYINT) AS minute_of_hour,
        CAST('Missing' AS VARCHAR) AS time_label_hhmm,
        CAST('Missing' AS VARCHAR) AS time_period,
        CAST(0 AS TINYINT) AS time_period_order
),
minutes AS (
    SELECT CAST(gs.m AS SMALLINT) AS minute_of_day
    FROM generate_series(0, 1439) AS gs(m)
),
minute_rows AS (
    SELECT
        CAST(minute_of_day + 1 AS INTEGER) AS time_key,
        minute_of_day,
        CAST(minute_of_day // 60 AS TINYINT) AS hour_number,
        CAST(minute_of_day % 60 AS TINYINT) AS minute_of_hour,
        CAST(
            lpad(CAST(minute_of_day // 60 AS VARCHAR), 2, '0')
            || ':'
            || lpad(CAST(minute_of_day % 60 AS VARCHAR), 2, '0')
            AS VARCHAR
        ) AS time_label_hhmm,
        CAST(
            CASE
                WHEN (minute_of_day // 60) BETWEEN 0 AND 5 THEN 'Early Morning (00–05)'
                WHEN (minute_of_day // 60) BETWEEN 6 AND 11 THEN 'Morning (06–11)'
                WHEN (minute_of_day // 60) BETWEEN 12 AND 16 THEN 'Afternoon (12–16)'
                WHEN (minute_of_day // 60) BETWEEN 17 AND 20 THEN 'Evening (17–20)'
                ELSE 'Night (21–23)'
            END AS VARCHAR
        ) AS time_period,
        CAST(
            CASE
                WHEN (minute_of_day // 60) BETWEEN 0 AND 5 THEN 1
                WHEN (minute_of_day // 60) BETWEEN 6 AND 11 THEN 2
                WHEN (minute_of_day // 60) BETWEEN 12 AND 16 THEN 3
                WHEN (minute_of_day // 60) BETWEEN 17 AND 20 THEN 4
                ELSE 5
            END AS TINYINT
        ) AS time_period_order
    FROM minutes
)
SELECT * FROM missing_row
UNION ALL
SELECT * FROM minute_rows
ORDER BY time_key
