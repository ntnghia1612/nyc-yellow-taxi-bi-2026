-- INV-06: OLAP parity (no 'ALL' double-counting) comparing DECIMAL(18,2) sums (abs diff < 0.01).
WITH fact_tot AS (
    SELECT
        CAST(SUM(recorded_trip_count) AS BIGINT) AS recorded_trip_count,
        CAST(SUM(valid_trip_count) AS BIGINT) AS valid_trip_count,
        CAST(
            COALESCE(SUM(CASE WHEN passenger_eligible_count = 1 THEN passenger_count ELSE 0 END), 0)
            AS BIGINT
        ) AS pax_sum,
        CAST(
            COALESCE(SUM(CASE WHEN revenue_eligible_count = 1 THEN total_amount ELSE 0 END), 0)
            AS DECIMAL(18, 2)
        ) AS rev_total,
        CAST(COALESCE(SUM(COALESCE(total_amount, 0)), 0) AS DECIMAL(18, 2)) AS gross_total
    FROM {{ ref('fact_taxi_trip') }}
),
cube_grand AS (
    SELECT
        COUNT(*) AS row_cnt,
        CAST(SUM(recorded_trip_count) AS BIGINT) AS recorded_trip_count,
        CAST(SUM(valid_trip_count) AS BIGINT) AS valid_trip_count,
        CAST(SUM(passenger_eligible_sum) AS BIGINT) AS pax_sum,
        CAST(SUM(revenue_eligible_total) AS DECIMAL(18, 2)) AS rev_total,
        CAST(SUM(recorded_gross_total) AS DECIMAL(18, 2)) AS gross_total
    FROM {{ ref('cube_taxi_trip') }}
    WHERE date_level = 'All'
      AND grouping_id = 127
      AND borough_name = 'ALL'
      AND vendor_name = 'ALL'
      AND payment_type_name = 'ALL'
      AND rate_code_name = 'ALL'
),
cube_leaf AS (
    SELECT
        COUNT(*) AS row_cnt,
        CAST(COALESCE(SUM(recorded_trip_count), -1) AS BIGINT) AS recorded_trip_count,
        CAST(COALESCE(SUM(valid_trip_count), -1) AS BIGINT) AS valid_trip_count,
        CAST(COALESCE(SUM(passenger_eligible_sum), -1) AS BIGINT) AS pax_sum,
        CAST(COALESCE(SUM(revenue_eligible_total), -1) AS DECIMAL(18, 2)) AS rev_total,
        CAST(COALESCE(SUM(recorded_gross_total), -1) AS DECIMAL(18, 2)) AS gross_total
    FROM {{ ref('cube_taxi_trip') }}
    WHERE date_level = 'Month'
      AND grouping_id = 0
      AND borough_name != 'ALL'
      AND vendor_name != 'ALL'
      AND payment_type_name != 'ALL'
      AND rate_code_name != 'ALL'
),
daily_tot AS (
    SELECT
        COUNT(*) AS row_cnt,
        CAST(COALESCE(SUM(recorded_trip_count), -1) AS BIGINT) AS recorded_trip_count,
        CAST(COALESCE(SUM(valid_trip_count), -1) AS BIGINT) AS valid_trip_count,
        CAST(COALESCE(SUM(passenger_count_eligible_sum), -1) AS BIGINT) AS pax_sum,
        CAST(COALESCE(SUM(revenue_eligible_total), -1) AS DECIMAL(18, 2)) AS rev_total,
        CAST(COALESCE(SUM(recorded_gross_total), -1) AS DECIMAL(18, 2)) AS gross_total
    FROM {{ ref('pbi_daily_kpi') }}
)
SELECT 'cube_grand' AS target, f.recorded_trip_count AS fact_cnt, g.recorded_trip_count AS tgt_cnt,
       f.rev_total AS fact_rev, g.rev_total AS tgt_rev
FROM fact_tot f, cube_grand g
WHERE g.row_cnt != 1
   OR f.recorded_trip_count != COALESCE(g.recorded_trip_count, -1)
   OR f.valid_trip_count != COALESCE(g.valid_trip_count, -1)
   OR f.pax_sum != COALESCE(g.pax_sum, -1)
   OR ABS(f.rev_total - COALESCE(g.rev_total, -1)) >= 0.01
   OR ABS(f.gross_total - COALESCE(g.gross_total, -1)) >= 0.01
UNION ALL
SELECT 'cube_leaf', f.recorded_trip_count, l.recorded_trip_count, f.rev_total, l.rev_total
FROM fact_tot f, cube_leaf l
WHERE l.row_cnt = 0
   OR f.recorded_trip_count != l.recorded_trip_count
   OR f.valid_trip_count != l.valid_trip_count
   OR f.pax_sum != l.pax_sum
   OR ABS(f.rev_total - l.rev_total) >= 0.01
   OR ABS(f.gross_total - l.gross_total) >= 0.01
UNION ALL
SELECT 'pbi_daily_kpi', f.recorded_trip_count, d.recorded_trip_count, f.rev_total, d.rev_total
FROM fact_tot f, daily_tot d
WHERE d.row_cnt = 0
   OR f.recorded_trip_count != d.recorded_trip_count
   OR f.valid_trip_count != d.valid_trip_count
   OR f.pax_sum != d.pax_sum
   OR ABS(f.rev_total - d.rev_total) >= 0.01
   OR ABS(f.gross_total - d.gross_total) >= 0.01
