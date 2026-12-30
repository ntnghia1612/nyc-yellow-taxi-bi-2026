{{ config(materialized='table', schema='dds') }}

WITH date_spine AS (
    SELECT CAST(gs.d AS DATE) AS full_date
    FROM generate_series(DATE '2024-01-01', DATE '2026-01-01', INTERVAL 1 DAY) AS gs(d)
),
missing_row AS (
    SELECT
        CAST(0 AS INTEGER) AS date_key,
        CAST(NULL AS DATE) AS full_date,
        CAST(0 AS INTEGER) AS year_number,
        CAST(0 AS TINYINT) AS quarter_number,
        CAST(0 AS TINYINT) AS month_number,
        CAST(0 AS TINYINT) AS day_of_month,
        CAST(0 AS TINYINT) AS day_of_week,
        CAST('Missing' AS VARCHAR) AS day_name,
        CAST('Missing' AS VARCHAR) AS month_name,
        CAST('Missing' AS VARCHAR) AS year_quarter,
        CAST('Missing' AS VARCHAR) AS year_month,
        CAST(0 AS TINYINT) AS days_in_month,
        CAST(false AS BOOLEAN) AS is_analysis_window,
        CAST(false AS BOOLEAN) AS is_weekend,
        CAST(false AS BOOLEAN) AS is_holiday,
        CAST(NULL AS VARCHAR) AS holiday_name
),
calendar_rows AS (
    SELECT
        CAST(strftime(d.full_date, '%Y%m%d') AS INTEGER) AS date_key,
        d.full_date,
        CAST(EXTRACT(YEAR FROM d.full_date) AS INTEGER) AS year_number,
        CAST(EXTRACT(QUARTER FROM d.full_date) AS TINYINT) AS quarter_number,
        CAST(EXTRACT(MONTH FROM d.full_date) AS TINYINT) AS month_number,
        CAST(EXTRACT(DAY FROM d.full_date) AS TINYINT) AS day_of_month,
        -- ISO day of week: 1 = Monday .. 7 = Sunday
        CAST(EXTRACT(ISODOW FROM d.full_date) AS TINYINT) AS day_of_week,
        CAST(strftime(d.full_date, '%A') AS VARCHAR) AS day_name,
        CAST(strftime(d.full_date, '%B') AS VARCHAR) AS month_name,
        CAST(
            CAST(EXTRACT(YEAR FROM d.full_date) AS VARCHAR)
            || '-Q'
            || CAST(EXTRACT(QUARTER FROM d.full_date) AS VARCHAR)
            AS VARCHAR
        ) AS year_quarter,
        CAST(strftime(d.full_date, '%Y-%m') AS VARCHAR) AS year_month,
        CAST(EXTRACT(DAY FROM LAST_DAY(d.full_date)) AS TINYINT) AS days_in_month,
        CAST(d.full_date >= DATE '2024-01-01' AND d.full_date <= DATE '2025-12-31' AS BOOLEAN)
            AS is_analysis_window,
        CAST(EXTRACT(ISODOW FROM d.full_date) IN (6, 7) AS BOOLEAN) AS is_weekend,
        CAST(h.full_date IS NOT NULL AS BOOLEAN) AS is_holiday,
        CAST(h.holiday_name AS VARCHAR) AS holiday_name
    FROM date_spine d
    LEFT JOIN {{ ref('us_federal_holidays') }} h
        ON h.full_date = d.full_date
)
SELECT * FROM missing_row
UNION ALL
SELECT * FROM calendar_rows
ORDER BY date_key
