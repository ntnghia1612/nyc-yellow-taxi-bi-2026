-- WARNING: DO NOT run `dbt run --full-refresh` against a multi-month dds.fact_taxi_trip!
-- stage.clean_trip holds only the latest batch (<= 2 months); --full-refresh wipes prior months.
{{
    config(
        materialized='incremental',
        schema='dds',
        incremental_strategy='append',
        on_schema_change='fail',
        pre_hook=[
            "{% if is_incremental() %} DELETE FROM {{ this }} WHERE source_file_id IN (SELECT DISTINCT source_file_id FROM {{ source('stage', 'clean_trip') }}) {% endif %}"
        ]
    )
}}

WITH src AS (
    SELECT
        c.*,
        CASE
            WHEN c.passenger_count = 1 THEN 1
            WHEN c.passenger_count BETWEEN 2 AND 4 THEN 2
            WHEN c.passenger_count BETWEEN 5 AND 6 THEN 3
            ELSE 4
        END AS pax_idx,
        CASE
            WHEN c.trip_distance IS NULL OR c.trip_distance <= 0 THEN 1
            WHEN c.trip_distance <= 2 THEN 2
            WHEN c.trip_distance <= 5 THEN 3
            WHEN c.trip_distance <= 10 THEN 4
            WHEN c.trip_distance <= 100 THEN 5
            ELSE 6
        END AS dist_idx,
        CASE
            WHEN UPPER(TRIM(c.store_and_fwd_flag)) = 'N' THEN 1
            WHEN UPPER(TRIM(c.store_and_fwd_flag)) = 'Y' THEN 2
            ELSE 3
        END AS saf_idx,
        CAST(timezone('UTC', CURRENT_TIMESTAMP) AS TIMESTAMP) AS load_ts
    FROM {{ source('stage', 'clean_trip') }} c
)
SELECT
    -- Keys (11)
    CAST(s.trip_key AS VARCHAR) AS trip_key,
    CAST(COALESCE(dp.date_key, 0) AS INTEGER) AS pickup_date_key,
    CAST(COALESCE(dd.date_key, 0) AS INTEGER) AS dropoff_date_key,
    CAST(
        COALESCE(EXTRACT(HOUR FROM s.tpep_pickup_datetime) * 60 + EXTRACT(MINUTE FROM s.tpep_pickup_datetime) + 1, 0)
        AS INTEGER
    ) AS pickup_time_key,
    CAST(
        COALESCE(EXTRACT(HOUR FROM s.tpep_dropoff_datetime) * 60 + EXTRACT(MINUTE FROM s.tpep_dropoff_datetime) + 1, 0)
        AS INTEGER
    ) AS dropoff_time_key,
    CAST(COALESCE(lp.location_key, 0) AS INTEGER) AS pickup_location_key,
    CAST(COALESCE(ld.location_key, 0) AS INTEGER) AS dropoff_location_key,
    CAST(
        CASE s.VendorID
            WHEN 1 THEN 1
            WHEN 2 THEN 2
            WHEN 6 THEN 3
            WHEN 7 THEN 4
            ELSE 0
        END AS INTEGER
    ) AS vendor_key,
    -- DQ13: RatecodeID 99 -> key 7 (Null/Unknown); only NULL/unmapped -> key 0.
    CAST(
        CASE s.RatecodeID
            WHEN 1 THEN 1
            WHEN 2 THEN 2
            WHEN 3 THEN 3
            WHEN 4 THEN 4
            WHEN 5 THEN 5
            WHEN 6 THEN 6
            WHEN 99 THEN 7
            ELSE 0
        END AS INTEGER
    ) AS rate_code_key,
    -- DQ13: Flex Fare (0) -> key 1; Unknown (5) -> key 6; only NULL/unmapped -> key 0.
    CAST(
        CASE s.payment_type
            WHEN 0 THEN 1
            WHEN 1 THEN 2
            WHEN 2 THEN 3
            WHEN 3 THEN 4
            WHEN 4 THEN 5
            WHEN 5 THEN 6
            WHEN 6 THEN 7
            ELSE 0
        END AS INTEGER
    ) AS payment_type_key,
    CAST((s.pax_idx - 1) * 18 + (s.dist_idx - 1) * 3 + s.saf_idx AS INTEGER)
        AS trip_profile_key,
    -- Raw Timestamps (2)
    CAST(s.tpep_pickup_datetime AS TIMESTAMP) AS pickup_ts,
    CAST(s.tpep_dropoff_datetime AS TIMESTAMP) AS dropoff_ts,
    -- Lineage (7)
    CAST(s.source_file_id AS INTEGER) AS source_file_id,
    CAST(s.source_row_number AS BIGINT) AS source_row_number,
    CAST(s.record_hash AS VARCHAR) AS record_hash,
    CAST(s.source_batch_id AS VARCHAR) AS source_batch_id,
    CAST(s.rule_version AS INTEGER) AS rule_version,
    s.load_ts AS dw_created_at,
    s.load_ts AS dw_updated_at,
    -- Operational (4)
    CAST(s.trip_distance AS DOUBLE) AS trip_distance,
    TRY_CAST(s.passenger_count AS INTEGER) AS passenger_count,
    CAST(s.trip_duration_sec AS DOUBLE) AS trip_duration_sec,
    CAST(s.avg_speed_mph AS DOUBLE) AS avg_speed_mph,
    -- Monetary (15)
    CAST(s.fare_amount AS DECIMAL(18, 2)) AS fare_amount,
    CAST(s.extra AS DECIMAL(18, 2)) AS extra,
    CAST(s.mta_tax AS DECIMAL(18, 2)) AS mta_tax,
    CAST(s.tip_amount AS DECIMAL(18, 2)) AS tip_amount,
    CAST(s.tolls_amount AS DECIMAL(18, 2)) AS tolls_amount,
    CAST(s.improvement_surcharge AS DECIMAL(18, 2)) AS improvement_surcharge,
    CAST(s.congestion_surcharge AS DECIMAL(18, 2)) AS congestion_surcharge,
    CAST(s.airport_fee AS DECIMAL(18, 2)) AS airport_fee,
    CAST(s.cbd_congestion_fee AS DECIMAL(18, 2)) AS cbd_congestion_fee,
    CAST(s.total_amount AS DECIMAL(18, 2)) AS total_amount,
    CAST(s.total_amount_ex_cbd AS DECIMAL(18, 2)) AS total_amount_ex_cbd,
    CAST(s.known_component_sum AS DECIMAL(18, 2)) AS known_component_sum,
    CAST(s.amount_residual_known AS DECIMAL(18, 2)) AS amount_residual_known,
    CAST(s.amount_residual_strict AS DECIMAL(18, 2)) AS amount_residual_strict,
    CAST(s.trip_tip_pct AS DECIMAL(18, 4)) AS trip_tip_pct,
    -- KPI Eligibility Masks (8)
    CAST(s.recorded_trip_count AS TINYINT) AS recorded_trip_count,
    CAST(s.valid_trip_count AS TINYINT) AS valid_trip_count,
    CAST(s.revenue_eligible_count AS TINYINT) AS revenue_eligible_count,
    CAST(s.passenger_eligible_count AS TINYINT) AS passenger_eligible_count,
    CAST(s.speed_eligible_count AS TINYINT) AS speed_eligible_count,
    CAST(s.tip_eligible_count AS TINYINT) AS tip_eligible_count,
    CAST(s.pickup_eligible_count AS TINYINT) AS pickup_eligible_count,
    CAST(s.dropoff_eligible_count AS TINYINT) AS dropoff_eligible_count,
    -- Descriptive Flags (4)
    CAST(s.is_flex_fare AS TINYINT) AS is_flex_fare,
    CAST(s.is_cbd_applicable AS TINYINT) AS is_cbd_applicable,
    CAST(s.is_pickup_mappable AS TINYINT) AS is_pickup_mappable,
    CAST(s.is_dropoff_mappable AS TINYINT) AS is_dropoff_mappable,
    -- Atomic Issue Flags (11)
    CAST(s.is_negative_fare AS TINYINT) AS is_negative_fare,
    CAST(s.is_negative_total AS TINYINT) AS is_negative_total,
    CAST(s.is_amount_over_cap AS TINYINT) AS is_amount_over_cap,
    CAST(s.is_distance_nonpositive AS TINYINT) AS is_distance_nonpositive,
    CAST(s.is_distance_outlier AS TINYINT) AS is_distance_outlier,
    CAST(s.is_duration_invalid AS TINYINT) AS is_duration_invalid,
    CAST(s.is_speed_outlier AS TINYINT) AS is_speed_outlier,
    CAST(s.is_passenger_unknown AS TINYINT) AS is_passenger_unknown,
    CAST(s.is_total_inconsistent AS TINYINT) AS is_total_inconsistent,
    CAST(s.is_fee_component_missing AS TINYINT) AS is_fee_component_missing,
    CAST(s.is_suspected_duplicate AS TINYINT) AS is_suspected_duplicate,
    -- Summary DQ (3)
    CAST(s.is_invalid_trip AS TINYINT) AS is_invalid_trip,
    CAST(s.quality_issue_count AS TINYINT) AS quality_issue_count,
    CAST(s.primary_dq_reason AS VARCHAR) AS primary_dq_reason
FROM src s
LEFT JOIN {{ ref('dim_date') }} dp
    ON dp.full_date = CAST(s.tpep_pickup_datetime AS DATE)
LEFT JOIN {{ ref('dim_date') }} dd
    ON dd.full_date = CAST(s.tpep_dropoff_datetime AS DATE)
LEFT JOIN {{ ref('dim_location') }} lp
    ON lp.location_id = CAST(s.PULocationID AS INTEGER)
LEFT JOIN {{ ref('dim_location') }} ld
    ON ld.location_id = CAST(s.DOLocationID AS INTEGER)
