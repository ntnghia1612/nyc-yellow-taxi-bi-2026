"""Pure DuckDB streaming SQL builders for raw unification, DQ01 dedup, and stage.clean_trip."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from pathlib import Path
from typing import Any

import duckdb
import pyarrow.parquet as pq

from custom.dw_config import (
    ANALYSIS_END,
    ANALYSIS_START,
    CANONICAL_TRIP_COLS,
    CBD_START,
    RULE_VERSION,
    find_upstream_dict,
    sql_ident,
    sql_str,
    utc_now_naive,
)

if "transformer" not in globals():
    try:
        from mage_ai.data_preparation.decorators import transformer
    except ImportError:  # Option A: mage-ai runs in Docker, omitted from Windows uv env.
        def transformer(func: Any) -> Any:
            return func

CANONICAL_COL_TYPES: dict[str, str] = {
    "VendorID": "BIGINT",
    "tpep_pickup_datetime": "TIMESTAMP",
    "tpep_dropoff_datetime": "TIMESTAMP",
    "passenger_count": "BIGINT",
    "trip_distance": "DOUBLE",
    "RatecodeID": "BIGINT",
    "store_and_fwd_flag": "VARCHAR",
    "PULocationID": "BIGINT",
    "DOLocationID": "BIGINT",
    "payment_type": "BIGINT",
    "fare_amount": "DOUBLE",
    "extra": "DOUBLE",
    "mta_tax": "DOUBLE",
    "tip_amount": "DOUBLE",
    "tolls_amount": "DOUBLE",
    "improvement_surcharge": "DOUBLE",
    "total_amount": "DOUBLE",
    "congestion_surcharge": "DOUBLE",
    "Airport_fee": "DOUBLE",
    "cbd_congestion_fee": "DOUBLE",
}

DOUBLE_COLS: frozenset[str] = frozenset(
    col for col, dtype in CANONICAL_COL_TYPES.items() if dtype == "DOUBLE"
)

DQ02_KEY_COLS: tuple[str, ...] = (
    "VendorID",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "PULocationID",
    "DOLocationID",
    "fare_amount",
    "total_amount",
)


def _qualified_col(col: str, alias: str = "") -> str:
    ident = sql_ident(col)
    return f"{alias}.{ident}" if alias else ident


def record_hash_sql(alias: str = "") -> str:
    """Build deterministic, NULL-safe, (-0.0)-normalized MD5 hash SQL over all 20 columns."""
    parts: list[str] = []
    for col in CANONICAL_TRIP_COLS:
        expr = _qualified_col(col, alias)
        if col in DOUBLE_COLS:
            # Normalize IEEE -0.0 to 0.0 so hash matches DuckDB GROUP BY equality.
            expr = f"CASE WHEN {expr} = 0 THEN 0.0 ELSE {expr} END"
        parts.append(expr)
    return f"md5(json_array({', '.join(parts)})::VARCHAR)"


def inspect_parquet_columns(file_path: Path) -> list[str]:
    """Read Parquet footer column names (case-sensitive) without loading row data."""
    with file_path.open("rb") as fh, pq.ParquetFile(fh) as pf:
        return list(pf.schema_arrow.names)


def build_raw_insert_sql(
    file_path: Path,
    source_file_id: int,
    batch_id: str,
) -> str:
    """Build streaming INSERT SQL aligning 2024/2025 schemas into stage.yellow_trip."""
    arrow_names = inspect_parquet_columns(file_path)
    arrow_set = set(arrow_names)
    # DuckDB identifiers are case-insensitive and rename duplicate-case Parquet columns (e.g.
    # "Airport_fee" + "airport_fee" -> "Airport_fee" + "airport_fee_1"). Map Arrow names by
    # column position to DuckDB's actual column names so COALESCE reads both columns cleanly.
    if len(arrow_names) != len({name.lower() for name in arrow_names}):
        probe_uri = sql_str(file_path.resolve().as_posix())
        with duckdb.connect(":memory:") as probe_con:
            duck_names = [
                row[0]
                for row in probe_con.execute(
                    f"DESCRIBE SELECT * FROM read_parquet({probe_uri})"
                ).fetchall()
            ]
        arrow_to_duck = dict(zip(arrow_names, duck_names, strict=True))
    else:
        arrow_to_duck = {name: name for name in arrow_names}

    select_exprs: list[str] = []

    for col in CANONICAL_TRIP_COLS:
        target_type = CANONICAL_COL_TYPES[col]
        if col == "Airport_fee":
            airport_variants = [
                arrow_to_duck[name] for name in ("Airport_fee", "airport_fee") if name in arrow_set
            ]
            if len(airport_variants) == 2:
                raw_expr = (
                    f"COALESCE(TRY_CAST({sql_ident(airport_variants[0])} AS {target_type}), "
                    f"TRY_CAST({sql_ident(airport_variants[1])} AS {target_type}))"
                )
            elif len(airport_variants) == 1:
                raw_expr = f"TRY_CAST({sql_ident(airport_variants[0])} AS {target_type})"
            else:
                raw_expr = f"CAST(NULL AS {target_type})"
        elif col in arrow_set:
            raw_expr = f"TRY_CAST({sql_ident(arrow_to_duck[col])} AS {target_type})"
        else:
            # Schema-level missing column (e.g., cbd_congestion_fee in 2024 files).
            raw_expr = f"CAST(NULL AS {target_type})"
        select_exprs.append(f"{raw_expr} AS {sql_ident(col)}")

    select_exprs.extend(
        [
            f"CAST({int(source_file_id)} AS INTEGER) AS source_file_id",
            "CAST(file_row_number + 1 AS BIGINT) AS source_row_number",
            f"{sql_str(batch_id)} AS source_batch_id",
        ]
    )
    target_cols = ", ".join(sql_ident(c) for c in CANONICAL_TRIP_COLS) + (
        ", source_file_id, source_row_number, source_batch_id"
    )
    return (
        f"INSERT INTO stage.yellow_trip ({target_cols}) "
        f"SELECT {', '.join(select_exprs)} "
        f"FROM read_parquet({sql_str(file_path.resolve().as_posix())}, file_row_number=true);"
    )


def build_dq01_duplicate_log_sql(
    source_file_id: int,
    batch_id: str,
    *,
    logged_at: datetime | None = None,
) -> str:
    """Build exact 2-phase NULL-safe 20-col DQ01 duplicate detection INSERT SQL for one file."""
    cols_20 = ", ".join(sql_ident(c) for c in CANONICAL_TRIP_COLS)
    cols_20_n = ", ".join(_qualified_col(c, "n") for c in CANONICAL_TRIP_COLS)
    rec_hash = record_hash_sql()
    fid = int(source_file_id)
    ts_utc = (logged_at if logged_at is not None else utc_now_naive()).isoformat(sep=" ")

    return f"""
    INSERT INTO audit.duplicate_log (
        source_file_id,
        source_row_number,
        record_hash,
        kept_source_row_number,
        batch_id,
        logged_at
    )
    WITH cand_hashes AS (
        SELECT hash({cols_20}) AS h
        FROM stage.yellow_trip
        WHERE source_file_id = {fid}
        GROUP BY 1
        HAVING COUNT(*) > 1
    ),
    cand_rows AS (
        SELECT n.source_file_id, n.source_row_number, {cols_20_n}
        FROM stage.yellow_trip n
        INNER JOIN cand_hashes k
            ON hash({cols_20_n}) = k.h
        WHERE n.source_file_id = {fid}
    ),
    ranked AS (
        SELECT
            source_file_id,
            source_row_number,
            {rec_hash} AS record_hash,
            ROW_NUMBER() OVER (
                PARTITION BY {cols_20}
                ORDER BY source_row_number ASC
            ) AS rn,
            FIRST_VALUE(source_row_number) OVER (
                PARTITION BY {cols_20}
                ORDER BY source_row_number ASC
            ) AS kept_source_row_number
        FROM cand_rows
    )
    SELECT
        source_file_id,
        source_row_number,
        record_hash,
        kept_source_row_number,
        {sql_str(batch_id)} AS batch_id,
        TIMESTAMP {sql_str(ts_utc)} AS logged_at
    FROM ranked
    WHERE rn > 1;
    """


def _money_cast(col: str, alias: str = "") -> str:
    return f"TRY_CAST(ROUND({_qualified_col(col, alias)}, 2) AS DECIMAL(18, 2))"


def build_clean_stage_sql(
    source_file_ids: Sequence[int],
    *,
    rule_version: int = RULE_VERSION,
) -> str:
    """Build CREATE OR REPLACE TABLE stage.clean_trip SQL for the specified source_file_ids.

    Order of operations:
      1. DQ01 exact 20-col dedup (anti-join audit.duplicate_log)
      2. DQ03 Analysis Window filter [2024-01-01, 2026-01-01) (strictly mutually exclusive)
      3. DQ02 7-col near-duplicate flagging (2-phase hash pre-filter + exact Pass 2)
      4. Canonical derived measures, DECIMAL(18,2) residuals, flags, KPI masks, primary_dq_reason
    """
    if not source_file_ids:
        raise ValueError("source_file_ids must be non-empty when building stage.clean_trip")
    id_list = ", ".join(str(int(fid)) for fid in source_file_ids)
    cols_20 = ", ".join(sql_ident(c) for c in CANONICAL_TRIP_COLS)
    cols_20_s = ", ".join(_qualified_col(c, "s") for c in CANONICAL_TRIP_COLS)
    cols_7 = ", ".join(sql_ident(c) for c in DQ02_KEY_COLS)
    cols_7_d = ", ".join(_qualified_col(c, "d") for c in DQ02_KEY_COLS)
    join_7 = " AND ".join(
        f"d.{sql_ident(c)} IS NOT DISTINCT FROM g.{sql_ident(c)}" for c in DQ02_KEY_COLS
    )
    struct_fields = ", ".join(f"{sql_ident(c)} := {sql_ident(c)}" for c in CANONICAL_TRIP_COLS)
    rec_hash_d = record_hash_sql("d")

    return f"""
    CREATE OR REPLACE TABLE stage.clean_trip AS
    WITH deduped AS (
        -- Step 1: DQ01 removal FIRST (anti-join audit.duplicate_log)
        -- Step 2: DQ03 Analysis Window filter SECOND (mutually exclusive with DQ01)
        SELECT
            s.source_file_id,
            s.source_row_number,
            s.source_batch_id,
            {cols_20_s}
        FROM stage.yellow_trip s
        LEFT JOIN audit.duplicate_log dl
            ON dl.source_file_id = s.source_file_id
           AND dl.source_row_number = s.source_row_number
        WHERE s.source_file_id IN ({id_list})
          AND dl.source_row_number IS NULL
          AND s.tpep_pickup_datetime >= TIMESTAMP '{ANALYSIS_START}'
          AND s.tpep_pickup_datetime < TIMESTAMP '{ANALYSIS_END}'
    ),
    dq02_cand_hashes AS (
        SELECT source_file_id, hash({cols_7}) AS h7
        FROM deduped
        GROUP BY 1, 2
        HAVING COUNT(*) > 1
    ),
    dq02_cand_rows AS (
        SELECT d.source_file_id, {cols_20}
        FROM deduped d
        INNER JOIN dq02_cand_hashes k
            ON d.source_file_id = k.source_file_id
           AND hash({cols_7_d}) = k.h7
    ),
    dq02_groups AS (
        SELECT source_file_id, {cols_7}
        FROM dq02_cand_rows
        GROUP BY source_file_id, {cols_7}
        HAVING COUNT(*) > 1 AND COUNT(DISTINCT struct_pack({struct_fields})) > 1
    ),
    typed AS (
        -- Compute trip_key & record_hash AFTER DQ02 join to avoid materializing MD5 across CTEs.
        SELECT
            md5(json_array(d.source_file_id, d.source_row_number)::VARCHAR) AS trip_key,
            d.source_file_id,
            d.source_row_number,
            {rec_hash_d} AS record_hash,
            d.source_batch_id,
            CAST({int(rule_version)} AS INTEGER) AS rule_version,
            d.VendorID,
            d.tpep_pickup_datetime,
            d.tpep_dropoff_datetime,
            d.passenger_count,
            d.trip_distance,
            d.RatecodeID,
            d.store_and_fwd_flag,
            d.PULocationID,
            d.DOLocationID,
            d.payment_type,
            {_money_cast('fare_amount', 'd')} AS fare_amount,
            {_money_cast('extra', 'd')} AS extra,
            {_money_cast('mta_tax', 'd')} AS mta_tax,
            {_money_cast('tip_amount', 'd')} AS tip_amount,
            {_money_cast('tolls_amount', 'd')} AS tolls_amount,
            {_money_cast('improvement_surcharge', 'd')} AS improvement_surcharge,
            {_money_cast('congestion_surcharge', 'd')} AS congestion_surcharge,
            {_money_cast('Airport_fee', 'd')} AS airport_fee,
            {_money_cast('cbd_congestion_fee', 'd')} AS cbd_congestion_fee,
            {_money_cast('total_amount', 'd')} AS total_amount,
            CASE
                WHEN d.fare_amount IS NOT NULL
                 AND (isnan(d.fare_amount) OR d.fare_amount >= 1e16)
                    THEN 1 ELSE 0
            END AS raw_fare_pos_overflow,
            CASE
                WHEN d.fare_amount IS NOT NULL
                 AND NOT isnan(d.fare_amount) AND d.fare_amount <= -1e16
                    THEN 1 ELSE 0
            END AS raw_fare_neg_overflow,
            CASE
                WHEN d.total_amount IS NOT NULL
                 AND (isnan(d.total_amount) OR d.total_amount >= 1e16)
                    THEN 1 ELSE 0
            END AS raw_total_pos_overflow,
            CASE
                WHEN d.total_amount IS NOT NULL
                 AND NOT isnan(d.total_amount) AND d.total_amount <= -1e16
                    THEN 1 ELSE 0
            END AS raw_total_neg_overflow,
            CASE WHEN g.source_file_id IS NOT NULL THEN 1 ELSE 0 END AS is_suspected_duplicate
        FROM deduped d
        LEFT JOIN dq02_groups g
            ON d.source_file_id = g.source_file_id
           AND {join_7}
    ),
    step1 AS (
        SELECT
            *,
            EPOCH(tpep_dropoff_datetime - tpep_pickup_datetime) AS trip_duration_sec,
            CAST(CASE WHEN payment_type = 0 THEN 1 ELSE 0 END AS TINYINT) AS is_flex_fare,
            CAST(
                CASE WHEN tpep_pickup_datetime >= TIMESTAMP '{CBD_START}' THEN 1 ELSE 0 END
                AS TINYINT
            ) AS is_cbd_applicable,
            CAST(CASE WHEN PULocationID BETWEEN 1 AND 263 THEN 1 ELSE 0 END AS TINYINT)
                AS is_pickup_mappable,
            CAST(CASE WHEN DOLocationID BETWEEN 1 AND 263 THEN 1 ELSE 0 END AS TINYINT)
                AS is_dropoff_mappable,
            CAST(
                CASE
                    WHEN fare_amount IS NULL
                      OR extra IS NULL
                      OR mta_tax IS NULL
                      OR tip_amount IS NULL
                      OR tolls_amount IS NULL
                      OR improvement_surcharge IS NULL
                      OR congestion_surcharge IS NULL
                      OR airport_fee IS NULL
                        THEN 1
                    ELSE 0
                END AS TINYINT
            ) AS is_non_cbd_component_missing,
            CAST(
                COALESCE(fare_amount, CAST(0 AS DECIMAL(18, 2)))
                + COALESCE(extra, CAST(0 AS DECIMAL(18, 2)))
                + COALESCE(mta_tax, CAST(0 AS DECIMAL(18, 2)))
                + COALESCE(tip_amount, CAST(0 AS DECIMAL(18, 2)))
                + COALESCE(tolls_amount, CAST(0 AS DECIMAL(18, 2)))
                + COALESCE(improvement_surcharge, CAST(0 AS DECIMAL(18, 2)))
                + COALESCE(congestion_surcharge, CAST(0 AS DECIMAL(18, 2)))
                + COALESCE(airport_fee, CAST(0 AS DECIMAL(18, 2)))
                + COALESCE(cbd_congestion_fee, CAST(0 AS DECIMAL(18, 2)))
                AS DECIMAL(18, 2)
            ) AS known_component_sum
        FROM typed
    ),
    step2 AS (
        SELECT
            *,
            CASE
                WHEN trip_duration_sec >= 60 AND trip_distance > 0
                    THEN trip_distance / (trip_duration_sec / 3600.0)
                ELSE NULL
            END AS avg_speed_mph,
            CASE
                WHEN total_amount IS NULL THEN NULL
                ELSE CAST(total_amount - known_component_sum AS DECIMAL(18, 2))
            END AS amount_residual_known,
            CASE
                WHEN is_non_cbd_component_missing = 1 OR total_amount IS NULL THEN NULL
                ELSE CAST(total_amount - known_component_sum AS DECIMAL(18, 2))
            END AS amount_residual_strict,
            CASE
                WHEN total_amount IS NULL THEN NULL
                ELSE CAST(
                    total_amount - COALESCE(cbd_congestion_fee, CAST(0 AS DECIMAL(18, 2)))
                    AS DECIMAL(18, 2)
                )
            END AS total_amount_ex_cbd,
            CAST(1 AS TINYINT) AS recorded_trip_count,
            CAST(
                CASE
                    WHEN tpep_dropoff_datetime > tpep_pickup_datetime
                     AND trip_duration_sec BETWEEN 60 AND 86400
                     AND trip_distance > 0 AND trip_distance <= 100
                     AND fare_amount >= 0 AND fare_amount <= 1000
                     AND total_amount > 0 AND total_amount <= 1000
                        THEN 1
                    ELSE 0
                END AS TINYINT
            ) AS valid_trip_count,
            CAST(
                CASE
                    WHEN total_amount > 0 AND total_amount <= 1000
                     AND fare_amount >= 0 AND fare_amount <= 1000
                     AND COALESCE(payment_type, -1) NOT IN (3, 4)
                        THEN 1
                    ELSE 0
                END AS TINYINT
            ) AS revenue_eligible_count,
            CAST(CASE WHEN PULocationID BETWEEN 1 AND 265 THEN 1 ELSE 0 END AS TINYINT)
                AS pickup_eligible_count,
            CAST(
                CASE
                    WHEN tpep_dropoff_datetime > tpep_pickup_datetime
                     AND DOLocationID BETWEEN 1 AND 265
                        THEN 1
                    ELSE 0
                END AS TINYINT
            ) AS dropoff_eligible_count
        FROM step1
    ),
    step3 AS (
        SELECT
            *,
            CAST(
                CASE
                    WHEN valid_trip_count = 1 AND passenger_count BETWEEN 1 AND 6 THEN 1
                    ELSE 0
                END AS TINYINT
            ) AS passenger_eligible_count,
            CAST(
                CASE
                    WHEN valid_trip_count = 1 AND avg_speed_mph > 0 AND avg_speed_mph <= 80 THEN 1
                    ELSE 0
                END AS TINYINT
            ) AS speed_eligible_count,
            CAST(
                CASE
                    WHEN valid_trip_count = 1
                     AND payment_type = 1
                     AND fare_amount >= 3.0
                     AND tip_amount >= 0
                     AND tip_amount <= CAST(2 AS DECIMAL(18, 2)) * fare_amount
                        THEN 1
                    ELSE 0
                END AS TINYINT
            ) AS tip_eligible_count,
            CAST(
                CASE WHEN fare_amount < 0 OR raw_fare_neg_overflow = 1 THEN 1 ELSE 0 END AS TINYINT
            ) AS is_negative_fare,
            CAST(
                CASE WHEN total_amount < 0 OR raw_total_neg_overflow = 1 THEN 1 ELSE 0 END
                AS TINYINT
            ) AS is_negative_total,
            CAST(
                CASE
                    WHEN total_amount > 1000
                      OR fare_amount > 1000
                      OR raw_total_pos_overflow = 1
                      OR raw_fare_pos_overflow = 1
                        THEN 1
                    ELSE 0
                END AS TINYINT
            ) AS is_amount_over_cap,
            CAST(
                CASE WHEN trip_distance <= 0 OR trip_distance IS NULL THEN 1 ELSE 0 END AS TINYINT
            ) AS is_distance_nonpositive,
            CAST(CASE WHEN trip_distance > 100 THEN 1 ELSE 0 END AS TINYINT)
                AS is_distance_outlier,
            CAST(
                CASE
                    WHEN tpep_pickup_datetime IS NULL
                      OR tpep_dropoff_datetime IS NULL
                      OR tpep_dropoff_datetime <= tpep_pickup_datetime
                      OR trip_duration_sec < 60
                      OR trip_duration_sec > 86400
                        THEN 1
                    ELSE 0
                END AS TINYINT
            ) AS is_duration_invalid,
            CAST(CASE WHEN avg_speed_mph > 80 THEN 1 ELSE 0 END AS TINYINT) AS is_speed_outlier,
            CAST(
                CASE
                    WHEN passenger_count IS NULL OR passenger_count <= 0 OR passenger_count > 6
                        THEN 1
                    ELSE 0
                END AS TINYINT
            ) AS is_passenger_unknown,
            CAST(
                CASE
                    WHEN is_non_cbd_component_missing = 1 OR total_amount IS NULL THEN NULL
                    WHEN ABS(amount_residual_strict) > 0.01 THEN 1
                    ELSE 0
                END AS TINYINT
            ) AS is_total_inconsistent,
            CAST(
                CASE
                    WHEN is_non_cbd_component_missing = 1
                      OR (is_cbd_applicable = 1 AND cbd_congestion_fee IS NULL)
                        THEN 1
                    ELSE 0
                END AS TINYINT
            ) AS is_fee_component_missing
        FROM step2
    )
    SELECT
        trip_key,
        source_file_id,
        source_row_number,
        record_hash,
        source_batch_id,
        rule_version,
        VendorID,
        tpep_pickup_datetime,
        tpep_dropoff_datetime,
        passenger_count,
        trip_distance,
        RatecodeID,
        store_and_fwd_flag,
        PULocationID,
        DOLocationID,
        payment_type,
        fare_amount,
        extra,
        mta_tax,
        tip_amount,
        tolls_amount,
        improvement_surcharge,
        congestion_surcharge,
        airport_fee,
        cbd_congestion_fee,
        total_amount,
        total_amount_ex_cbd,
        known_component_sum,
        amount_residual_known,
        amount_residual_strict,
        trip_duration_sec,
        avg_speed_mph,
        CASE
            WHEN tip_eligible_count = 1
                THEN CAST(ROUND(100.0 * tip_amount / fare_amount, 4) AS DECIMAL(18, 4))
            ELSE NULL
        END AS trip_tip_pct,
        recorded_trip_count,
        valid_trip_count,
        revenue_eligible_count,
        passenger_eligible_count,
        speed_eligible_count,
        tip_eligible_count,
        pickup_eligible_count,
        dropoff_eligible_count,
        is_flex_fare,
        is_cbd_applicable,
        is_pickup_mappable,
        is_dropoff_mappable,
        is_non_cbd_component_missing,
        is_negative_fare,
        is_negative_total,
        is_amount_over_cap,
        is_distance_nonpositive,
        is_distance_outlier,
        is_duration_invalid,
        is_speed_outlier,
        is_passenger_unknown,
        is_total_inconsistent,
        is_fee_component_missing,
        CAST(is_suspected_duplicate AS TINYINT) AS is_suspected_duplicate,
        CAST(CASE WHEN valid_trip_count = 0 THEN 1 ELSE 0 END AS TINYINT) AS is_invalid_trip,
        CAST(
            is_negative_fare
            + is_negative_total
            + is_amount_over_cap
            + is_distance_nonpositive
            + is_distance_outlier
            + is_duration_invalid
            + is_speed_outlier
            + is_passenger_unknown
            + COALESCE(is_total_inconsistent, 0)
            + is_fee_component_missing
            + is_suspected_duplicate
            AS TINYINT
        ) AS quality_issue_count,
        CASE
            WHEN is_duration_invalid = 1 THEN 'DURATION_INVALID'
            WHEN is_negative_total = 1 OR total_amount <= 0
              OR (total_amount IS NULL AND raw_total_pos_overflow = 0)
                THEN 'NEGATIVE_OR_ZERO_TOTAL'
            WHEN is_negative_fare = 1 OR fare_amount < 0
              OR (fare_amount IS NULL AND raw_fare_pos_overflow = 0)
                THEN 'NEGATIVE_FARE'
            WHEN is_amount_over_cap = 1 THEN 'AMOUNT_OVER_CAP'
            WHEN is_distance_nonpositive = 1 THEN 'DISTANCE_NONPOSITIVE'
            WHEN is_distance_outlier = 1 THEN 'DISTANCE_OUTLIER'
            WHEN is_speed_outlier = 1 THEN 'SPEED_OUTLIER'
            WHEN is_suspected_duplicate = 1 THEN 'SUSPECTED_DUPLICATE'
            WHEN is_passenger_unknown = 1 THEN 'PASSENGER_UNKNOWN'
            WHEN is_fee_component_missing = 1 THEN 'FEE_COMPONENT_MISSING'
            WHEN is_total_inconsistent = 1 THEN 'TOTAL_INCONSISTENT'
            ELSE 'CLEAN'
        END AS primary_dq_reason
    FROM step3;
    """


def build_clean_stage_table(
    con: duckdb.DuckDBPyConnection,
    source_file_ids: Sequence[int],
    *,
    rule_version: int = RULE_VERSION,
) -> int:
    """Materialize stage.clean_trip in DuckDB and return its row count."""
    sql = build_clean_stage_sql(source_file_ids, rule_version=rule_version)
    con.execute(sql)
    return int(con.execute("SELECT COUNT(*) FROM stage.clean_trip").fetchone()[0])


@transformer
def clean_stage(data: dict[str, Any], *args: Any, **kwargs: Any) -> dict[str, Any]:
    """Mage AI transformer block attaching SQL transformation config (no RAM copy)."""
    upstream = find_upstream_dict(
        (data, *args),
        "files_to_stage",
        fallback=kwargs.get("staging_plan"),
        label="clean_stage",
    )
    return {
        **upstream,
        "rule_version": int(kwargs.get("rule_version", upstream.get("rule_version", RULE_VERSION))),
        "transform_mode": "duckdb_streaming_sql",
    }
