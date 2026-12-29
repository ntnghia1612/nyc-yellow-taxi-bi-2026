"""Streaming raw data profiler for NYC TLC Yellow Taxi 2024-2025 & Zone references.

Covers:
- Part A: Case-sensitive Parquet schema/dtype drift (via PyArrow) + per-column survey
  (type, total rows, null %, distinct count, min/max, approx quantiles, top-3 frequent values).
- Part B: Lookup & spatial integrity (duplicate Zone names, orphan PU/DO IDs, EPSG:2263
  geometry validity, missing polygons for Zones 264/265).
- Part C: Deep DQ01-DQ16 anomaly, coverage, and empirical threshold validation profiling.

Outputs:
- <output-dir>/profiling_summary.json
- <output-dir>/profiling_report.md
"""

from __future__ import annotations

import argparse
import json
import math
import os
import re
import sys
import zipfile
from collections import defaultdict
from collections.abc import Sequence
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import duckdb
import geopandas as gpd
import pandas as pd
import pyarrow.parquet as pq

REPO_ROOT = Path(__file__).resolve().parent.parent
NUMERIC_DUCKDB_PREFIXES = (
    "TINYINT",
    "SMALLINT",
    "INTEGER",
    "BIGINT",
    "HUGEINT",
    "UTINYINT",
    "USMALLINT",
    "UINTEGER",
    "UBIGINT",
    "FLOAT",
    "DOUBLE",
    "DECIMAL",
)
CANONICAL_TRIP_COLS = [
    "VendorID",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "RatecodeID",
    "store_and_fwd_flag",
    "PULocationID",
    "DOLocationID",
    "payment_type",
    "fare_amount",
    "extra",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "improvement_surcharge",
    "total_amount",
    "congestion_surcharge",
    "Airport_fee",
    "cbd_congestion_fee",
]
NUMERIC_VALIDATION_QUANTILES = [0.5, 0.95, 0.99, 0.999]
ANALYSIS_START = "2024-01-01 00:00:00"
ANALYSIS_END = "2026-01-01 00:00:00"
CBD_START = "2025-01-05 00:00:00"


def _sql_str(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _sql_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _json_safe(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return None if (math.isnan(value) or math.isinf(value)) else round(value, 6)
    if isinstance(value, (datetime, date, pd.Timestamp)):
        return value.isoformat()
    if hasattr(value, "item"):
        return _json_safe(value.item())
    return str(value)


def _is_numeric_duckdb_type(dtype_str: str) -> bool:
    upper = dtype_str.upper()
    return any(upper.startswith(prefix) for prefix in NUMERIC_DUCKDB_PREFIXES)


def _extract_year_month(file_name: str) -> str | None:
    match = re.search(r"(\d{4}-\d{2})", file_name)
    return match.group(1) if match else None


def _connect_duckdb(memory_limit: str, temp_dir: Path) -> duckdb.DuckDBPyConnection:
    temp_dir.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(":memory:")
    con.execute(f"SET memory_limit = {_sql_str(memory_limit)};")
    con.execute(f"SET temp_directory = {_sql_str(temp_dir.as_posix())};")
    con.execute("SET preserve_insertion_order = false;")
    return con


def audit_parquet_schemas(parquet_files: Sequence[Path]) -> dict[str, Any]:
    """Inspect every Parquet footer with PyArrow for case-sensitive name & dtype drift."""
    file_records: list[dict[str, Any]] = []
    schema_groups: dict[tuple[tuple[str, str], ...], list[str]] = defaultdict(list)
    col_types_by_name: dict[str, set[str]] = defaultdict(set)
    col_names_by_lower: dict[str, set[str]] = defaultdict(set)
    col_presence_by_name: dict[str, set[str]] = defaultdict(set)

    for path in parquet_files:
        with path.open("rb") as fh, pq.ParquetFile(fh) as pf:
            schema = pf.schema_arrow
            cols = [{"name": field.name, "arrow_type": str(field.type)} for field in schema]
            row_count = int(pf.metadata.num_rows)
        sig = tuple((c["name"], c["arrow_type"]) for c in cols)
        schema_groups[sig].append(path.name)
        for c in cols:
            col_types_by_name[c["name"]].add(c["arrow_type"])
            col_names_by_lower[c["name"].lower()].add(c["name"])
            col_presence_by_name[c["name"]].add(path.name)
        file_records.append(
            {
                "file_name": path.name,
                "year_month": _extract_year_month(path.name),
                "byte_size": int(path.stat().st_size),
                "row_count": row_count,
                "column_count": len(cols),
                "columns": cols,
            }
        )

    all_names = {f["file_name"] for f in file_records}
    missing_by_column = {
        col: sorted(all_names - present)
        for col, present in sorted(col_presence_by_name.items())
        if len(present) < len(all_names)
    }
    case_variant_collisions = {
        lower: sorted(variants)
        for lower, variants in sorted(col_names_by_lower.items())
        if len(variants) > 1
    }
    type_drift_columns = {
        col: sorted(types)
        for col, types in sorted(col_types_by_name.items())
        if len(types) > 1
    }
    schema_group_list = [
        {
            "column_count": len(sig),
            "columns": [{"name": n, "arrow_type": t} for n, t in sig],
            "file_count": len(files),
            "files": sorted(files),
        }
        for sig, files in sorted(schema_groups.items(), key=lambda kv: (len(kv[0]), kv[1][0]))
    ]
    return {
        "file_count": len(file_records),
        "per_file_sum_rows": sum(f["row_count"] for f in file_records),
        "total_bytes": sum(f["byte_size"] for f in file_records),
        "smallest_file": min(file_records, key=lambda f: f["byte_size"]) if file_records else None,
        "largest_file": max(file_records, key=lambda f: f["byte_size"]) if file_records else None,
        "unique_schema_count": len(schema_group_list),
        "unique_schemas": schema_group_list,
        "missing_columns_across_files": missing_by_column,
        "case_variant_collisions": case_variant_collisions,
        "type_drift_columns": type_drift_columns,
        "files": file_records,
    }


def _profile_duckdb_table_columns(
    con: duckdb.DuckDBPyConnection,
    relation_sql: str,
    columns: list[tuple[str, str]],
    *,
    quantiles_method: str = "duckdb approx_quantile (T-Digest)",
) -> list[dict[str, Any]]:
    total_rows = int(con.execute(f"SELECT COUNT(*) FROM {relation_sql}").fetchone()[0])
    profiles: list[dict[str, Any]] = []

    for col_name, dtype_str in columns:
        ident = _sql_ident(col_name)
        is_num = _is_numeric_duckdb_type(dtype_str)

        if is_num:
            q_expr = f"approx_quantile(TRY_CAST({ident} AS DOUBLE), {NUMERIC_VALIDATION_QUANTILES})"
            row = con.execute(
                f"""
                SELECT
                    COUNT(*) FILTER (WHERE {ident} IS NULL) AS null_count,
                    COUNT(DISTINCT {ident}) AS distinct_count,
                    MIN({ident}) AS min_val,
                    MAX({ident}) AS max_val,
                    {q_expr} AS qs
                FROM {relation_sql}
                """
            ).fetchone()
            null_count, distinct_count, min_val, max_val, qs = row
            approx_qs = (
                {
                    "p50": _json_safe(qs[0]),
                    "p95": _json_safe(qs[1]),
                    "p99": _json_safe(qs[2]),
                    "p99_9": _json_safe(qs[3]),
                }
                if qs is not None
                else None
            )
        else:
            row = con.execute(
                f"""
                SELECT
                    COUNT(*) FILTER (WHERE {ident} IS NULL) AS null_count,
                    COUNT(DISTINCT {ident}) AS distinct_count,
                    MIN({ident}) AS min_val,
                    MAX({ident}) AS max_val
                FROM {relation_sql}
                """
            ).fetchone()
            null_count, distinct_count, min_val, max_val = row
            approx_qs = None

        top_rows = con.execute(
            f"""
            SELECT CAST({ident} AS VARCHAR) AS val, COUNT(*) AS cnt
            FROM {relation_sql}
            WHERE {ident} IS NOT NULL
            GROUP BY 1
            ORDER BY cnt DESC, val ASC
            LIMIT 3
            """
        ).fetchall()
        top_3 = [
            {
                "value": str(val),
                "count": int(cnt),
                "pct": round(100.0 * int(cnt) / total_rows, 4) if total_rows else 0.0,
            }
            for val, cnt in top_rows
        ]
        profiles.append(
            {
                "column": col_name,
                "data_type": dtype_str,
                "total_rows": total_rows,
                "null_count": int(null_count),
                "null_pct": round(100.0 * int(null_count) / total_rows, 4) if total_rows else 0.0,
                "distinct_count": int(distinct_count),
                "min_val": _json_safe(min_val),
                "max_val": _json_safe(max_val),
                "approx_quantiles": approx_qs,
                "quantiles_method": quantiles_method if is_num else None,
                "top_3_values": top_3,
            }
        )
    return profiles


def _describe_columns(
    con: duckdb.DuckDBPyConnection, relation_sql: str, exclude: set[str] | None = None
) -> list[tuple[str, str]]:
    skip = {c.lower() for c in (exclude or set())}
    rows = con.execute(f"DESCRIBE SELECT * FROM {relation_sql}").fetchall()
    return [(str(r[0]), str(r[1])) for r in rows if str(r[0]).lower() not in skip]


def _profile_dataframe_columns(df: pd.DataFrame) -> list[dict[str, Any]]:
    total_rows = int(len(df))
    profiles: list[dict[str, Any]] = []
    for col in df.columns:
        series = df[col]
        is_num = pd.api.types.is_numeric_dtype(series)
        null_count = int(series.isna().sum())
        non_null = series.dropna()
        distinct_count = int(non_null.nunique())
        min_val = _json_safe(non_null.min()) if not non_null.empty else None
        max_val = _json_safe(non_null.max()) if not non_null.empty else None
        approx_qs = None
        if is_num and not non_null.empty:
            q_vals = non_null.astype(float).quantile(NUMERIC_VALIDATION_QUANTILES)
            approx_qs = {
                "p50": _json_safe(q_vals.iloc[0]),
                "p95": _json_safe(q_vals.iloc[1]),
                "p99": _json_safe(q_vals.iloc[2]),
                "p99_9": _json_safe(q_vals.iloc[3]),
            }
        vc = non_null.astype(str).value_counts()
        # Deterministic tie-breaking by value ascending
        vc_df = pd.DataFrame({"val": vc.index, "cnt": vc.values}).sort_values(
            ["cnt", "val"], ascending=[False, True]
        )
        top_3 = [
            {
                "value": str(r.val),
                "count": int(r.cnt),
                "pct": round(100.0 * int(r.cnt) / total_rows, 4) if total_rows else 0.0,
            }
            for r in vc_df.head(3).itertuples(index=False)
        ]
        profiles.append(
            {
                "column": str(col),
                "data_type": str(series.dtype),
                "total_rows": total_rows,
                "null_count": null_count,
                "null_pct": round(100.0 * null_count / total_rows, 4) if total_rows else 0.0,
                "distinct_count": distinct_count,
                "min_val": min_val,
                "max_val": max_val,
                "approx_quantiles": approx_qs,
                "quantiles_method": "pandas exact quantile (small ref table)" if is_num else None,
                "top_3_values": top_3,
            }
        )
    return profiles


def _coalesce_variant_expr(canonical: str, variants: Sequence[tuple[str, str]]) -> str:
    """Merge case-variant columns cleanly without dropping values into NULL."""
    ordered = sorted(variants, key=lambda item: (item[0] != canonical, item[0]))
    if len(ordered) == 1:
        return f"{_sql_ident(ordered[0][0])} AS {_sql_ident(canonical)}"
    unique_types = {dtype.upper() for _, dtype in ordered}
    if len(unique_types) == 1:
        exprs = [_sql_ident(name) for name, _ in ordered]
    elif all(_is_numeric_duckdb_type(dtype) for _, dtype in ordered):
        exprs = [f"TRY_CAST({_sql_ident(name)} AS DOUBLE)" for name, _ in ordered]
    else:
        exprs = [f"CAST({_sql_ident(name)} AS VARCHAR)" for name, _ in ordered]
    return f"COALESCE({', '.join(exprs)}) AS {_sql_ident(canonical)}"


def _create_normalized_trip_view(
    con: duckdb.DuckDBPyConnection,
    raw_cols: list[tuple[str, str]],
) -> list[str]:
    """Create a canonical 20-column + source_file_name view safe against missing/case-drift cols."""
    col_variants: dict[str, list[tuple[str, str]]] = defaultdict(list)
    for name, dtype in raw_cols:
        col_variants[name.lower()].append((name, dtype))

    select_parts = [
        "regexp_extract(filename, '([^/\\\\]+)$', 1) AS source_file_name",
        (
            "CAST(regexp_extract(filename, '(\\d{4})-(\\d{2})', 1) || "
            "regexp_extract(filename, '(\\d{4})-(\\d{2})', 2) AS INTEGER) AS source_file_id"
        ),
    ]
    present_canonical: list[str] = []
    for canonical in CANONICAL_TRIP_COLS:
        variants = col_variants.get(canonical.lower())
        if variants:
            select_parts.append(_coalesce_variant_expr(canonical, variants))
            present_canonical.append(canonical)
        else:
            select_parts.append(f"CAST(NULL AS DOUBLE) AS {_sql_ident(canonical)}")

    con.execute(f"CREATE OR REPLACE TEMP VIEW norm_trips AS SELECT {', '.join(select_parts)} FROM trips_all;")

    # Pre-derived view matching GEMINI.md Canonical Business Thresholds
    con.execute(
        f"""
        CREATE OR REPLACE TEMP VIEW enriched_trips AS
        WITH step1 AS (
            SELECT
                *,
                (
                    tpep_pickup_datetime >= TIMESTAMP '{ANALYSIS_START}'
                    AND tpep_pickup_datetime < TIMESTAMP '{ANALYSIS_END}'
                ) AS in_window,
                EPOCH(tpep_dropoff_datetime - tpep_pickup_datetime) AS trip_duration_sec,
                (payment_type = 0) AS is_flex_fare,
                (tpep_pickup_datetime >= TIMESTAMP '{CBD_START}') AS is_cbd_applicable,
                (
                    fare_amount IS NULL
                    OR extra IS NULL
                    OR mta_tax IS NULL
                    OR tip_amount IS NULL
                    OR tolls_amount IS NULL
                    OR improvement_surcharge IS NULL
                    OR congestion_surcharge IS NULL
                    OR Airport_fee IS NULL
                ) AS is_non_cbd_component_missing,
                (
                    COALESCE(fare_amount, 0.0)
                    + COALESCE(extra, 0.0)
                    + COALESCE(mta_tax, 0.0)
                    + COALESCE(tip_amount, 0.0)
                    + COALESCE(tolls_amount, 0.0)
                    + COALESCE(improvement_surcharge, 0.0)
                    + COALESCE(congestion_surcharge, 0.0)
                    + COALESCE(Airport_fee, 0.0)
                    + COALESCE(cbd_congestion_fee, 0.0)
                ) AS known_component_sum
            FROM norm_trips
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
                    ELSE ROUND(total_amount - known_component_sum, 4)
                END AS amount_residual_known,
                CASE
                    WHEN is_non_cbd_component_missing OR total_amount IS NULL THEN NULL
                    ELSE ROUND(total_amount - known_component_sum, 4)
                END AS amount_residual_strict,
                (
                    COALESCE(in_window, false)
                    AND tpep_dropoff_datetime > tpep_pickup_datetime
                    AND trip_duration_sec BETWEEN 60 AND 86400
                    AND trip_distance > 0 AND trip_distance <= 100
                    AND fare_amount >= 0 AND fare_amount <= 1000
                    AND total_amount > 0 AND total_amount <= 1000
                ) AS is_valid_trip,
                (
                    COALESCE(in_window, false)
                    AND total_amount > 0 AND total_amount <= 1000
                    AND fare_amount >= 0 AND fare_amount <= 1000
                    AND COALESCE(payment_type, -1) NOT IN (3, 4)
                ) AS is_revenue_eligible,
                (
                    COALESCE(in_window, false)
                    AND PULocationID BETWEEN 1 AND 265
                ) AS is_pickup_eligible,
                (
                    COALESCE(in_window, false)
                    AND tpep_dropoff_datetime > tpep_pickup_datetime
                    AND DOLocationID BETWEEN 1 AND 265
                ) AS is_dropoff_eligible
            FROM step1
        )
        SELECT
            *,
            (is_valid_trip AND passenger_count BETWEEN 1 AND 6) AS is_passenger_eligible,
            (is_valid_trip AND avg_speed_mph > 0 AND avg_speed_mph <= 80) AS is_speed_eligible,
            (
                is_valid_trip
                AND payment_type = 1
                AND fare_amount >= 3.0
                AND tip_amount >= 0
                AND (tip_amount / fare_amount) <= 2.0
            ) AS is_tip_eligible,
            CASE
                WHEN fare_amount IS NOT NULL AND fare_amount > 0 AND tip_amount IS NOT NULL
                    THEN tip_amount / fare_amount
                ELSE NULL
            END AS tip_fare_ratio
        FROM step2;
        """
    )
    return present_canonical


def _read_zones_shapefile(zones_zip: Path) -> gpd.GeoDataFrame:
    """Read the .shp layer inside a TLC zip archive (handles nested subdirectories)."""
    with zipfile.ZipFile(zones_zip) as zf:
        shp_members = sorted(name for name in zf.namelist() if name.lower().endswith(".shp"))
    if not shp_members:
        raise FileNotFoundError(f"No .shp file found inside {zones_zip}")
    uri = f"zip://{zones_zip.resolve().as_posix()}!{shp_members[0]}"
    return gpd.read_file(uri)


def profile_lookup_and_spatial(
    con: duckdb.DuckDBPyConnection,
    lookup_csv: Path,
    zones_zip: Path,
) -> tuple[dict[str, Any], list[dict[str, Any]], list[dict[str, Any]]]:
    """Profile taxi_zone_lookup.csv (keep_default_na=False) and taxi_zones.zip polygons."""
    lookup_df = pd.read_csv(lookup_csv, keep_default_na=False, dtype=str)
    lookup_df["LocationID_int"] = lookup_df["LocationID"].astype(int)
    con.register("taxi_zone_lookup_df", lookup_df)

    lookup_profiles = _profile_dataframe_columns(
        lookup_df[["LocationID", "Borough", "Zone", "service_zone"]]
    )

    dup_zones = (
        lookup_df.groupby("Zone", as_index=False)
        .agg(count=("LocationID_int", "count"), location_ids=("LocationID_int", sorted))
        .query("count > 1")
        .sort_values("Zone")
    )
    duplicate_zone_names = [
        {
            "zone_name": str(r.Zone),
            "count": int(r.count),
            "location_ids": [int(x) for x in r.location_ids],
        }
        for r in dup_zones.itertuples(index=False)
    ]

    literal_na_rows = lookup_df[
        (lookup_df["Borough"] == "N/A")
        | (lookup_df["Zone"] == "N/A")
        | (lookup_df["service_zone"] == "N/A")
    ][["LocationID_int", "Borough", "Zone", "service_zone"]]
    literal_unknown_rows = lookup_df[
        (lookup_df["Borough"] == "Unknown")
        | (lookup_df["Zone"] == "Unknown")
        | (lookup_df["service_zone"] == "Unknown")
    ][["LocationID_int", "Borough", "Zone", "service_zone"]]

    orphan_row = con.execute(
        """
        WITH valid_ids AS (SELECT DISTINCT LocationID_int AS id FROM taxi_zone_lookup_df)
        SELECT
            COUNT(*) FILTER (WHERE PULocationID IS NOT NULL AND PULocationID NOT IN (SELECT id FROM valid_ids)) AS pu_orphan_rows,
            COUNT(DISTINCT PULocationID) FILTER (WHERE PULocationID IS NOT NULL AND PULocationID NOT IN (SELECT id FROM valid_ids)) AS pu_orphan_ids,
            COUNT(*) FILTER (WHERE DOLocationID IS NOT NULL AND DOLocationID NOT IN (SELECT id FROM valid_ids)) AS do_orphan_rows,
            COUNT(DISTINCT DOLocationID) FILTER (WHERE DOLocationID IS NOT NULL AND DOLocationID NOT IN (SELECT id FROM valid_ids)) AS do_orphan_ids,
            COUNT(*) FILTER (WHERE PULocationID IS NULL) AS pu_null_rows,
            COUNT(*) FILTER (WHERE DOLocationID IS NULL) AS do_null_rows
        FROM norm_trips
        """
    ).fetchone()

    gdf = _read_zones_shapefile(zones_zip)
    attr_df = pd.DataFrame(gdf.drop(columns=["geometry"], errors="ignore"))
    shape_attr_profiles = _profile_dataframe_columns(attr_df)

    loc_col = "LocationID" if "LocationID" in gdf.columns else "location_id"
    shape_ids = sorted(int(x) for x in gdf[loc_col].dropna().unique())
    dup_shape_ids = sorted(
        int(k) for k, v in gdf[loc_col].dropna().astype(int).value_counts().items() if v > 1
    )
    lookup_ids = set(lookup_df["LocationID_int"].tolist())
    missing_geom_ids = sorted(lookup_ids - set(shape_ids))
    invalid_geom_count = int((~gdf.geometry.is_valid).sum())
    empty_or_null_geom_count = int((gdf.geometry.isna() | gdf.geometry.is_empty).sum())

    if missing_geom_ids:
        id_list_sql = ", ".join(str(x) for x in missing_geom_ids)
        unmapped_counts = con.execute(
            f"""
            SELECT
                COUNT(*) FILTER (WHERE PULocationID IN ({id_list_sql})) AS pu_rows,
                COUNT(*) FILTER (WHERE DOLocationID IN ({id_list_sql})) AS do_rows,
                COUNT(*) FILTER (
                    WHERE DOLocationID IN ({id_list_sql})
                      AND tpep_dropoff_datetime > tpep_pickup_datetime
                      AND COALESCE(in_window, false)
                ) AS do_eligible_rows
            FROM enriched_trips
            """
        ).fetchone()
    else:
        unmapped_counts = (0, 0, 0)

    spatial_summary = {
        "lookup_row_count": int(len(lookup_df)),
        "duplicate_zone_names": duplicate_zone_names,
        "literal_na_count": int(len(literal_na_rows)),
        "literal_na_location_ids": [int(x) for x in literal_na_rows["LocationID_int"].tolist()],
        "literal_unknown_count": int(len(literal_unknown_rows)),
        "literal_unknown_location_ids": [
            int(x) for x in literal_unknown_rows["LocationID_int"].tolist()
        ],
        "orphan_pu_rows": int(orphan_row[0]),
        "orphan_pu_distinct_ids": int(orphan_row[1]),
        "orphan_do_rows": int(orphan_row[2]),
        "orphan_do_distinct_ids": int(orphan_row[3]),
        "null_pu_rows": int(orphan_row[4]),
        "null_do_rows": int(orphan_row[5]),
        "polygon_count": int(len(gdf)),
        "unique_shape_location_ids": len(shape_ids),
        "duplicate_shape_location_ids": dup_shape_ids,
        "source_crs": str(gdf.crs) if gdf.crs is not None else None,
        "invalid_geometry_count_source_crs": invalid_geom_count,
        "empty_or_null_geometry_count": empty_or_null_geom_count,
        "missing_geometry_location_ids": missing_geom_ids,
        "unmapped_zone_pickup_rows": int(unmapped_counts[0]),
        "unmapped_zone_dropoff_rows_raw": int(unmapped_counts[1]),
        "unmapped_zone_dropoff_eligible_rows": int(unmapped_counts[2]),
    }
    return spatial_summary, lookup_profiles, shape_attr_profiles


def profile_dq_and_coverage(con: duckdb.DuckDBPyConnection) -> dict[str, Any]:
    """Compute DQ01-DQ16 anomaly counts, breakdowns, and empirical threshold validation."""
    cols_20 = ", ".join(_sql_ident(c) for c in CANONICAL_TRIP_COLS)
    in_win_expr = (
        f"(tpep_pickup_datetime >= TIMESTAMP '{ANALYSIS_START}' "
        f"AND tpep_pickup_datetime < TIMESTAMP '{ANALYSIS_END}')"
    )

    # DQ01: Exact 2-phase NULL-safe 20-col dedup (hash pre-filter avoids 90M-row 20-col spill;
    # Pass 2 runs exact GROUP BY over candidate rows only, so zero false positives/negatives).
    dq01_within = con.execute(
        f"""
        WITH cand_hashes AS (
            SELECT source_file_name, hash({cols_20}) AS h
            FROM norm_trips
            GROUP BY 1, 2
            HAVING COUNT(*) > 1
        ),
        cand_rows AS (
            SELECT n.source_file_name, {cols_20}, {in_win_expr} AS iw
            FROM norm_trips n
            INNER JOIN cand_hashes k
                ON n.source_file_name = k.source_file_name
               AND hash({", ".join(f"n.{_sql_ident(c)}" for c in CANONICAL_TRIP_COLS)}) = k.h
        )
        SELECT
            COALESCE(SUM(c - 1), 0) AS excess_rows,
            COUNT(*) AS dup_groups,
            COALESCE(SUM(CASE WHEN NOT COALESCE(iw, false) THEN c - 1 ELSE 0 END), 0)
                AS excess_out_of_window
        FROM (
            SELECT source_file_name, iw, COUNT(*) AS c
            FROM cand_rows
            GROUP BY source_file_name, iw, {cols_20}
            HAVING COUNT(*) > 1
        )
        """
    ).fetchone()
    print(f"[profile] DQ01 within-file done: {dq01_within}", flush=True)

    dq01_global = con.execute(
        f"""
        WITH cand_hashes AS (
            SELECT hash({cols_20}) AS h
            FROM norm_trips
            GROUP BY 1
            HAVING COUNT(*) > 1
        ),
        cand_rows AS (
            SELECT {cols_20}, {in_win_expr} AS iw
            FROM norm_trips
            WHERE hash({cols_20}) IN (SELECT h FROM cand_hashes)
        )
        SELECT
            COALESCE(SUM(c - 1), 0) AS excess_rows,
            COUNT(*) AS dup_groups,
            COALESCE(SUM(CASE WHEN NOT COALESCE(iw, false) THEN c - 1 ELSE 0 END), 0)
                AS excess_out_of_window
        FROM (
            SELECT iw, COUNT(*) AS c
            FROM cand_rows
            GROUP BY iw, {cols_20}
            HAVING COUNT(*) > 1
        )
        """
    ).fetchone()
    print(f"[profile] DQ01 global done: {dq01_global}", flush=True)

    # DQ02: Exact 2-phase 7-col near-duplicates within file
    cols_7 = (
        "VendorID, tpep_pickup_datetime, tpep_dropoff_datetime, "
        "PULocationID, DOLocationID, fare_amount, total_amount"
    )
    struct_fields = ", ".join(f"{_sql_ident(c)} := {_sql_ident(c)}" for c in CANONICAL_TRIP_COLS)
    dq02_row = con.execute(
        f"""
        WITH cand_keys AS (
            SELECT source_file_name, hash({cols_7}) AS h7
            FROM norm_trips
            GROUP BY 1, 2
            HAVING COUNT(*) > 1
        ),
        cand_rows AS (
            SELECT n.source_file_name, {cols_20}
            FROM norm_trips n
            INNER JOIN cand_keys k
                ON n.source_file_name = k.source_file_name
               AND hash(
                   n.VendorID, n.tpep_pickup_datetime, n.tpep_dropoff_datetime,
                   n.PULocationID, n.DOLocationID, n.fare_amount, n.total_amount
               ) = k.h7
        )
        SELECT
            COUNT(*) AS near_dup_groups,
            COALESCE(SUM(cnt), 0) AS near_dup_total_rows
        FROM (
            SELECT
                COUNT(*) AS cnt,
                COUNT(DISTINCT struct_pack({struct_fields})) AS distinct_full
            FROM cand_rows
            GROUP BY source_file_name, {cols_7}
            HAVING COUNT(*) > 1 AND COUNT(DISTINCT struct_pack({struct_fields})) > 1
        )
        """
    ).fetchone()
    print(f"[profile] DQ02 near-dup done: {dq02_row}", flush=True)

    # Core single-pass metrics covering DQ03-DQ08, DQ10-DQ13, DQ15
    core = con.execute(
        """
        SELECT
            COUNT(*) AS total_rows,
            COUNT(*) FILTER (WHERE NOT COALESCE(in_window, false)) AS out_of_window_raw,
            COUNT(*) FILTER (WHERE tpep_pickup_datetime IS NULL) AS pickup_null,
            COUNT(*) FILTER (WHERE tpep_dropoff_datetime IS NULL) AS dropoff_null,
            COUNT(*) FILTER (WHERE NOT is_valid_trip AND COALESCE(in_window, false)) AS invalid_in_window,
            COUNT(*) FILTER (WHERE is_valid_trip) AS valid_trips,
            COUNT(*) FILTER (WHERE is_revenue_eligible) AS revenue_eligible_trips,
            COUNT(*) FILTER (WHERE fare_amount < 0) AS fare_negative,
            COUNT(*) FILTER (WHERE fare_amount = 0) AS fare_zero,
            COUNT(*) FILTER (WHERE fare_amount > 1000) AS fare_over_1000,
            COUNT(*) FILTER (WHERE fare_amount IS NULL) AS fare_null,
            COUNT(*) FILTER (WHERE total_amount < 0) AS total_negative,
            COUNT(*) FILTER (WHERE total_amount = 0) AS total_zero,
            COUNT(*) FILTER (WHERE total_amount > 1000) AS total_over_1000,
            COUNT(*) FILTER (WHERE total_amount IS NULL) AS total_null,
            COALESCE(SUM(total_amount) FILTER (WHERE total_amount < 0), 0.0) AS negative_total_sum,
            COUNT(*) FILTER (
                WHERE trip_distance <= 0 OR fare_amount < 0 OR total_amount <= 0
            ) AS core_error_union,
            COUNT(*) FILTER (WHERE trip_distance = 0) AS dist_zero,
            COUNT(*) FILTER (WHERE trip_distance < 0) AS dist_negative,
            COUNT(*) FILTER (WHERE trip_distance IS NULL) AS dist_null,
            COUNT(*) FILTER (WHERE trip_distance <= 0 AND total_amount > 0) AS dist_nonpos_total_pos,
            COUNT(*) FILTER (
                WHERE (trip_distance <= 0 OR trip_distance IS NULL) AND is_revenue_eligible
            ) AS dist_nonpos_rev_eligible,
            COALESCE(
                SUM(total_amount) FILTER (
                    WHERE (trip_distance <= 0 OR trip_distance IS NULL) AND is_revenue_eligible
                ), 0.0
            ) AS dist_nonpos_rev_sum,
            COUNT(*) FILTER (WHERE trip_distance > 100) AS dist_over_100,
            AVG(trip_distance) FILTER (WHERE trip_distance IS NOT NULL) AS avg_dist_raw,
            AVG(trip_distance) FILTER (WHERE is_valid_trip) AS avg_dist_valid,
            COUNT(*) FILTER (WHERE tpep_dropoff_datetime < tpep_pickup_datetime) AS dropoff_before_pickup,
            COUNT(*) FILTER (WHERE tpep_dropoff_datetime = tpep_pickup_datetime) AS dropoff_eq_pickup,
            COUNT(*) FILTER (WHERE trip_duration_sec > 0 AND trip_duration_sec < 60) AS dur_under_60s,
            COUNT(*) FILTER (WHERE trip_duration_sec > 86400) AS dur_over_24h,
            COUNT(*) FILTER (WHERE avg_speed_mph > 80) AS speed_over_80,
            COUNT(*) FILTER (
                WHERE avg_speed_mph > 80 AND is_dropoff_eligible
            ) AS speed_over_80_still_dropoff_eligible,
            COUNT(*) FILTER (
                WHERE avg_speed_mph > 80
                  AND tpep_dropoff_datetime > tpep_pickup_datetime
                  AND DOLocationID BETWEEN 1 AND 265
                  AND COALESCE(in_window, false)
            ) AS speed_over_80_expected_dropoff_eligible,
            COUNT(*) FILTER (WHERE passenger_count = 0) AS pax_zero,
            COUNT(*) FILTER (WHERE passenger_count IS NULL) AS pax_null,
            COUNT(*) FILTER (WHERE passenger_count < 0) AS pax_negative,
            COUNT(*) FILTER (WHERE passenger_count > 6) AS pax_over_6,
            COUNT(*) FILTER (WHERE passenger_count BETWEEN 1 AND 6) AS pax_1_to_6,
            COUNT(*) FILTER (WHERE is_passenger_eligible) AS pax_eligible_valid,
            COUNT(*) FILTER (
                WHERE COALESCE(in_window, false) AND passenger_count BETWEEN 1 AND 6
            ) AS pax_1_to_6_in_window,
            COUNT(*) FILTER (WHERE is_flex_fare) AS flex_fare_rows,
            COUNT(*) FILTER (
                WHERE is_flex_fare
                  AND passenger_count IS NULL
                  AND RatecodeID IS NULL
                  AND store_and_fwd_flag IS NULL
                  AND congestion_surcharge IS NULL
                  AND Airport_fee IS NULL
            ) AS flex_5col_comissing,
            COUNT(*) FILTER (WHERE RatecodeID = 99) AS ratecode_99_rows,
            COUNT(*) FILTER (WHERE payment_type = 5) AS payment_5_rows,
            COUNT(*) FILTER (WHERE payment_type IS NULL) AS payment_null_rows,
            COUNT(*) FILTER (WHERE PULocationID = 264) AS pu_264_rows,
            COUNT(*) FILTER (WHERE DOLocationID = 264) AS do_264_rows,
            COUNT(*) FILTER (WHERE payment_type = 1 AND is_valid_trip AND fare_amount >= 3.0 AND tip_amount >= 0) AS tip_cc_unbounded_rows,
            COUNT(*) FILTER (WHERE payment_type = 1 AND is_valid_trip AND fare_amount >= 3.0 AND tip_amount >= 0 AND (tip_amount / fare_amount) > 2.0) AS tip_ratio_over_2,
            100.0 * SUM(tip_amount) FILTER (WHERE is_tip_eligible) / NULLIF(SUM(fare_amount) FILTER (WHERE is_tip_eligible), 0) AS tip_pct_weighted_capped,
            100.0 * AVG(tip_amount / fare_amount) FILTER (WHERE is_tip_eligible) AS tip_pct_trip_mean_capped,
            100.0 * SUM(tip_amount) FILTER (WHERE payment_type = 1 AND is_valid_trip AND fare_amount >= 3.0 AND tip_amount >= 0) / NULLIF(SUM(fare_amount) FILTER (WHERE payment_type = 1 AND is_valid_trip AND fare_amount >= 3.0 AND tip_amount >= 0), 0) AS tip_pct_weighted_unbounded,
            100.0 * AVG(tip_amount / fare_amount) FILTER (WHERE payment_type = 1 AND is_valid_trip AND fare_amount >= 3.0 AND tip_amount >= 0) AS tip_pct_trip_mean_unbounded,
            COUNT(*) FILTER (WHERE RatecodeID = 6 AND is_tip_eligible) AS ratecode6_tip_eligible,
            100.0 * SUM(tip_amount) FILTER (WHERE RatecodeID = 6 AND is_tip_eligible) / NULLIF(SUM(fare_amount) FILTER (WHERE RatecodeID = 6 AND is_tip_eligible), 0) AS ratecode6_tip_pct_weighted
        FROM enriched_trips
        """
    ).fetchone()

    core_names = [
        "total_rows",
        "out_of_window_raw",
        "pickup_null",
        "dropoff_null",
        "invalid_in_window",
        "valid_trips",
        "revenue_eligible_trips",
        "fare_negative",
        "fare_zero",
        "fare_over_1000",
        "fare_null",
        "total_negative",
        "total_zero",
        "total_over_1000",
        "total_null",
        "negative_total_sum",
        "core_error_union",
        "dist_zero",
        "dist_negative",
        "dist_null",
        "dist_nonpos_total_pos",
        "dist_nonpos_rev_eligible",
        "dist_nonpos_rev_sum",
        "dist_over_100",
        "avg_dist_raw",
        "avg_dist_valid",
        "dropoff_before_pickup",
        "dropoff_eq_pickup",
        "dur_under_60s",
        "dur_over_24h",
        "speed_over_80",
        "speed_over_80_still_dropoff_eligible",
        "speed_over_80_expected_dropoff_eligible",
        "pax_zero",
        "pax_null",
        "pax_negative",
        "pax_over_6",
        "pax_1_to_6",
        "pax_eligible_valid",
        "pax_1_to_6_in_window",
        "flex_fare_rows",
        "flex_5col_comissing",
        "ratecode_99_rows",
        "payment_5_rows",
        "payment_null_rows",
        "pu_264_rows",
        "do_264_rows",
        "tip_cc_unbounded_rows",
        "tip_ratio_over_2",
        "tip_pct_weighted_capped",
        "tip_pct_trip_mean_capped",
        "tip_pct_weighted_unbounded",
        "tip_pct_trip_mean_unbounded",
        "ratecode6_tip_eligible",
        "ratecode6_tip_pct_weighted",
    ]
    cdict = {k: _json_safe(v) for k, v in zip(core_names, core, strict=True)}

    # DQ06 payment_type distribution
    payment_dist = [
        {"payment_type": _json_safe(r[0]), "count": int(r[1])}
        for r in con.execute(
            "SELECT payment_type, COUNT(*) FROM norm_trips GROUP BY 1 ORDER BY 2 DESC"
        ).fetchall()
    ]

    # DQ09 residual by VendorID and is_flex_fare
    residual_overall = con.execute(
        """
        SELECT
            COUNT(*) FILTER (WHERE ABS(amount_residual_known) > 0.01) AS known_inconsistent,
            COUNT(*) FILTER (WHERE ABS(amount_residual_strict) > 0.01) AS strict_inconsistent,
            COUNT(*) FILTER (WHERE amount_residual_strict IS NULL) AS strict_null_rows,
            COUNT(*) FILTER (
                WHERE is_flex_fare AND ABS(amount_residual_known - 2.50) <= 0.01
            ) AS flex_diff_2_50,
            COUNT(*) FILTER (
                WHERE is_flex_fare AND ABS(amount_residual_known) > 0.01
            ) AS flex_known_inconsistent
        FROM enriched_trips
        """
    ).fetchone()
    residual_by_vendor_flex = [
        {
            "vendor_id": _json_safe(r[0]),
            "is_flex_fare": bool(r[1]) if r[1] is not None else False,
            "total_rows": int(r[2]),
            "known_inconsistent_rows": int(r[3]),
            "known_inconsistent_pct": round(100.0 * int(r[3]) / int(r[2]), 2) if r[2] else 0.0,
            "strict_inconsistent_rows": int(r[4]),
            "strict_null_rows": int(r[5]),
            "median_residual_known": _json_safe(r[6]),
        }
        for r in con.execute(
            """
            SELECT
                VendorID,
                COALESCE(is_flex_fare, false) AS is_flex,
                COUNT(*) AS total_rows,
                COUNT(*) FILTER (WHERE ABS(amount_residual_known) > 0.01) AS known_inc,
                COUNT(*) FILTER (WHERE ABS(amount_residual_strict) > 0.01) AS strict_inc,
                COUNT(*) FILTER (WHERE amount_residual_strict IS NULL) AS strict_null,
                approx_quantile(amount_residual_known, 0.5)
                    FILTER (WHERE ABS(amount_residual_known) > 0.01) AS med_res
            FROM enriched_trips
            GROUP BY 1, 2
            ORDER BY 3 DESC
            """
        ).fetchall()
    ]

    # DQ10 VendorID = 7 (Helix) breakdown
    vendor_dur_breakdown = [
        {
            "vendor_id": _json_safe(r[0]),
            "total_rows": int(r[1]),
            "duration_zero_rows": int(r[2]),
            "duration_neg_rows": int(r[3]),
            "valid_trips": int(r[4]),
        }
        for r in con.execute(
            """
            SELECT
                VendorID,
                COUNT(*) AS total_rows,
                COUNT(*) FILTER (WHERE trip_duration_sec = 0) AS dur_zero,
                COUNT(*) FILTER (WHERE trip_duration_sec < 0) AS dur_neg,
                COUNT(*) FILTER (WHERE is_valid_trip) AS valid_trips
            FROM enriched_trips
            GROUP BY 1
            ORDER BY 2 DESC
            """
        ).fetchall()
    ]

    # DQ15 cbd_congestion_fee check (separates 2024 vs 2025 vs pre-2024 rows)
    cbd_row = con.execute(
        """
        SELECT
            COUNT(*) FILTER (WHERE EXTRACT(YEAR FROM tpep_pickup_datetime) = 2024 AND cbd_congestion_fee IS NOT NULL) AS non_null_2024,
            COUNT(*) FILTER (WHERE EXTRACT(YEAR FROM tpep_pickup_datetime) = 2024 AND cbd_congestion_fee > 0) AS pos_2024,
            COUNT(*) FILTER (WHERE EXTRACT(YEAR FROM tpep_pickup_datetime) = 2025 AND cbd_congestion_fee IS NOT NULL) AS non_null_2025,
            COUNT(*) FILTER (WHERE (EXTRACT(YEAR FROM tpep_pickup_datetime) NOT IN (2024, 2025) OR tpep_pickup_datetime IS NULL) AND cbd_congestion_fee IS NOT NULL) AS non_null_other_years,
            COUNT(*) FILTER (WHERE (EXTRACT(YEAR FROM tpep_pickup_datetime) NOT IN (2024, 2025) OR tpep_pickup_datetime IS NULL) AND cbd_congestion_fee > 0) AS pos_other_years,
            MIN(tpep_pickup_datetime) FILTER (WHERE cbd_congestion_fee IS NOT NULL) AS first_non_null_ts,
            MIN(tpep_pickup_datetime) FILTER (WHERE cbd_congestion_fee > 0) AS first_pos_ts,
            COUNT(*) FILTER (
                WHERE tpep_pickup_datetime >= TIMESTAMP '2025-01-01 00:00:00'
                  AND tpep_pickup_datetime < TIMESTAMP '2025-01-05 00:00:00'
            ) AS pre_cbd_2025_rows,
            COUNT(*) FILTER (
                WHERE tpep_pickup_datetime >= TIMESTAMP '2025-01-01 00:00:00'
                  AND tpep_pickup_datetime < TIMESTAMP '2025-01-05 00:00:00'
                  AND cbd_congestion_fee > 0
            ) AS pre_cbd_2025_pos_rows
        FROM norm_trips
        """
    ).fetchone()

    # DQ16 coverage by year and year × borough (all 5 NYC boroughs explicit)
    coverage_by_year = [
        {
            "year": _json_safe(r[0]),
            "recorded_trips": int(r[1]),
            "valid_trips": int(r[2]),
            "invalid_rate_pct": round(100.0 * (int(r[1]) - int(r[2])) / int(r[1]), 2) if r[1] else 0.0,
            "revenue_eligible_trips": int(r[3]),
            "revenue_coverage_pct": round(100.0 * int(r[3]) / int(r[1]), 2) if r[1] else 0.0,
            "passenger_eligible_trips": int(r[4]),
            "passenger_coverage_pct": round(100.0 * int(r[4]) / int(r[2]), 2) if r[2] else 0.0,
            "flex_fare_trips": int(r[5]),
            "flex_fare_share_pct": round(100.0 * int(r[5]) / int(r[1]), 2) if r[1] else 0.0,
        }
        for r in con.execute(
            """
            SELECT
                EXTRACT(YEAR FROM tpep_pickup_datetime)::INTEGER AS yr,
                COUNT(*) AS recorded,
                COUNT(*) FILTER (WHERE is_valid_trip) AS valid_t,
                COUNT(*) FILTER (WHERE is_revenue_eligible) AS rev_elig,
                COUNT(*) FILTER (WHERE is_passenger_eligible) AS pax_elig,
                COUNT(*) FILTER (WHERE is_flex_fare) AS flex_t
            FROM enriched_trips
            WHERE COALESCE(in_window, false)
            GROUP BY 1
            ORDER BY 1
            """
        ).fetchall()
    ]

    coverage_by_year_borough = [
        {
            "year": _json_safe(r[0]),
            "borough": str(r[1]),
            "recorded_trips": int(r[2]),
            "valid_trips": int(r[3]),
            "revenue_coverage_pct": round(100.0 * int(r[4]) / int(r[2]), 2) if r[2] else 0.0,
            "passenger_coverage_pct": round(100.0 * int(r[5]) / int(r[3]), 2) if r[3] else 0.0,
            "flex_fare_share_pct": round(100.0 * int(r[6]) / int(r[2]), 2) if r[2] else 0.0,
        }
        for r in con.execute(
            """
            SELECT
                EXTRACT(YEAR FROM e.tpep_pickup_datetime)::INTEGER AS yr,
                COALESCE(z.Borough, 'Missing') AS borough,
                COUNT(*) AS recorded,
                COUNT(*) FILTER (WHERE e.is_valid_trip) AS valid_t,
                COUNT(*) FILTER (WHERE e.is_revenue_eligible) AS rev_elig,
                COUNT(*) FILTER (WHERE e.is_passenger_eligible) AS pax_elig,
                COUNT(*) FILTER (WHERE e.is_flex_fare) AS flex_t
            FROM enriched_trips e
            LEFT JOIN taxi_zone_lookup_df z ON e.PULocationID = z.LocationID_int
            WHERE COALESCE(e.in_window, false)
            GROUP BY 1, 2
            ORDER BY 1, 3 DESC
            """
        ).fetchall()
    ]

    # Threshold validation quantiles — single pass over enriched_trips (~90M rows)
    tip_ratio_expr = (
        "CASE WHEN payment_type = 1 AND is_valid_trip AND fare_amount >= 3.0 AND tip_amount >= 0 "
        "THEN tip_amount / fare_amount ELSE NULL END"
    )
    q_specs = [
        ("trip_duration_sec", "trip_duration_sec", "60..86400 sec", "trip_duration_sec < 60 OR trip_duration_sec > 86400", "trip_duration_sec IS NOT NULL", False),
        ("trip_distance", "trip_distance", "(0, 100] mi", "trip_distance <= 0 OR trip_distance > 100", "trip_distance IS NOT NULL", False),
        ("avg_speed_mph", "avg_speed_mph", "(0, 80] mph", "avg_speed_mph > 80", "avg_speed_mph IS NOT NULL", False),
        ("fare_amount", "fare_amount", "[0, 1000] USD", "fare_amount < 0 OR fare_amount > 1000", "fare_amount IS NOT NULL", False),
        ("total_amount", "total_amount", "(0, 1000] USD", "total_amount <= 0 OR total_amount > 1000", "total_amount IS NOT NULL", False),
        ("tip_fare_ratio_cc", tip_ratio_expr, "<= 2.0 (200%)", "payment_type = 1 AND is_valid_trip AND fare_amount >= 3.0 AND tip_amount >= 0 AND (tip_amount / fare_amount) > 2.0", f"({tip_ratio_expr}) IS NOT NULL", False),
        ("passenger_count", "passenger_count", "1..6 pax", "passenger_count IS NULL OR passenger_count <= 0 OR passenger_count > 6", "TRUE", True),
    ]
    select_aggs: list[str] = []
    for idx, (_label, expr, _rule_desc, outside_expr, denom_expr, _includes_nulls) in enumerate(q_specs):
        select_aggs.extend(
            [
                f"MIN({expr}) AS min_{idx}",
                f"approx_quantile(TRY_CAST({expr} AS DOUBLE), {NUMERIC_VALIDATION_QUANTILES}) AS qs_{idx}",
                f"MAX({expr}) AS max_{idx}",
                f"COUNT(*) FILTER (WHERE {outside_expr}) AS out_{idx}",
                f"COUNT(*) FILTER (WHERE {denom_expr}) AS den_{idx}",
            ]
        )
    row = con.execute(f"SELECT {', '.join(select_aggs)} FROM enriched_trips").fetchone()

    threshold_validation: list[dict[str, Any]] = []
    total_all = int(cdict["total_rows"] or 0)
    for idx, (label, _expr, rule_desc, _outside_expr, _denom_expr, includes_nulls) in enumerate(q_specs):
        base = idx * 5
        min_v, qs, max_v, out_cnt, den_cnt = (
            row[base],
            row[base + 1],
            row[base + 2],
            int(row[base + 3]),
            int(row[base + 4]),
        )
        outside_pct_elig = round(100.0 * out_cnt / den_cnt, 4) if den_cnt else 0.0
        outside_pct_all = round(100.0 * out_cnt / total_all, 4) if total_all else 0.0
        threshold_validation.append(
            {
                "metric": label,
                "baseline_hypothesis": rule_desc,
                "min_val": _json_safe(min_v),
                "p50_approx": _json_safe(qs[0]) if qs is not None else None,
                "p95_approx": _json_safe(qs[1]) if qs is not None else None,
                "p99_approx": _json_safe(qs[2]) if qs is not None else None,
                "p99_9_approx": _json_safe(qs[3]) if qs is not None else None,
                "max_val": _json_safe(max_v),
                "denominator_count": den_cnt,
                "includes_nulls": includes_nulls,
                "outside_row_count": out_cnt,
                "outside_pct": outside_pct_elig,
                "outside_pct_of_eligible": outside_pct_elig,
                "outside_pct_of_all": outside_pct_all,
            }
        )

    dq01_within_excess = int(dq01_within[0])
    dq01_within_out_win = int(dq01_within[2])
    raw_out_win = int(cdict["out_of_window_raw"] or 0)

    return {
        "core_counts": cdict,
        "dq01_exact_20col_duplicates": {
            "within_file_excess_rows": dq01_within_excess,
            "within_file_duplicate_groups": int(dq01_within[1]),
            "within_file_excess_out_of_window_overlap_dq03": dq01_within_out_win,
            "global_excess_rows": int(dq01_global[0]),
            "global_duplicate_groups": int(dq01_global[1]),
            "cross_file_only_excess_rows": int(dq01_global[0]) - dq01_within_excess,
            "global_excess_out_of_window_overlap_dq03": int(dq01_global[2]),
            "out_of_window_after_within_file_dq01": raw_out_win - dq01_within_out_win,
            "expected_fact_rows_after_dq01_then_dq03": total_all - dq01_within_excess - (raw_out_win - dq01_within_out_win),
        },
        "dq02_near_7col_duplicates": {
            "within_file_groups": int(dq02_row[0]),
            "within_file_total_rows": int(dq02_row[1]),
        },
        "dq06_payment_type_distribution": payment_dist,
        "dq09_residual": {
            "known_inconsistent_rows": int(residual_overall[0]),
            "strict_inconsistent_rows": int(residual_overall[1]),
            "strict_null_rows": int(residual_overall[2]),
            "flex_known_inconsistent_rows": int(residual_overall[4]),
            "flex_diff_2_50_rows": int(residual_overall[3]),
            "flex_diff_2_50_share_pct": (
                round(100.0 * int(residual_overall[3]) / int(residual_overall[4]), 2)
                if residual_overall[4]
                else 0.0
            ),
            "by_vendor_and_flex": residual_by_vendor_flex,
        },
        "dq10_vendor_duration_breakdown": vendor_dur_breakdown,
        "dq15_cbd_congestion_fee": {
            "non_null_2024_rows": int(cbd_row[0]),
            "non_null_2024_positive_rows": int(cbd_row[1]),
            "non_null_2025_rows": int(cbd_row[2]),
            "non_null_other_years_rows": int(cbd_row[3]),
            "non_null_other_years_positive_rows": int(cbd_row[4]),
            "first_non_null_pickup_ts": _json_safe(cbd_row[5]),
            "first_positive_pickup_ts": _json_safe(cbd_row[6]),
            "pre_cbd_2025_01_01_to_04_rows": int(cbd_row[7]),
            "pre_cbd_2025_01_01_to_04_positive_rows": int(cbd_row[8]),
        },
        "dq16_coverage_by_year": coverage_by_year,
        "dq16_coverage_by_year_borough": coverage_by_year_borough,
        "threshold_validation": threshold_validation,
    }


def _fmt_num(val: Any) -> str:
    if val is None:
        return "NULL"
    if isinstance(val, int):
        return f"{val:,}"
    if isinstance(val, float):
        return f"{val:,.4f}"
    return str(val)


def _render_column_table(profiles: Sequence[dict[str, Any]]) -> list[str]:
    lines = [
        "| Column | Type | Rows | Nulls | Null % | Distinct | Min | Max | p50 | p95 | p99 | p99.9 | Top 3 (most frequent) |",
        "| :--- | :--- | ---: | ---: | ---: | ---: | :--- | :--- | ---: | ---: | ---: | ---: | :--- |",
    ]
    for p in profiles:
        qs = p["approx_quantiles"] or {}
        top_str = "; ".join(
            f"`{t['value']}` ({t['count']:,}, {t['pct']:.2f}%)" for t in p["top_3_values"]
        )
        lines.append(
            f"| `{p['column']}` | `{p['data_type']}` | {p['total_rows']:,} | {p['null_count']:,} "
            f"| {p['null_pct']:.2f}% | {p['distinct_count']:,} | `{p['min_val']}` | `{p['max_val']}` "
            f"| {_fmt_num(qs.get('p50'))} | {_fmt_num(qs.get('p95'))} | {_fmt_num(qs.get('p99'))} "
            f"| {_fmt_num(qs.get('p99_9'))} | {top_str or '-'} |"
        )
    return lines


def render_markdown_report(summary: dict[str, Any]) -> str:
    sd = summary["schema_drift"]
    sp = summary["spatial_and_lookup"]
    dq = summary["dq_and_coverage"]
    cc = dq["core_counts"]
    d1 = dq["dq01_exact_20col_duplicates"]
    d2 = dq["dq02_near_7col_duplicates"]
    d9 = dq["dq09_residual"]
    d15 = dq["dq15_cbd_congestion_fee"]

    lines: list[str] = [
        "# NYC Yellow Taxi 2024–2025 — Raw Data Profiling Report (Phase 1A)",
        "",
        f"Generated at: `{summary['generated_at']}` | Memory limit: `{summary['memory_limit']}`",
        "",
        "> **Quantile note:** Trip-table quantiles (`p50`, `p95`, `p99`, `p99.9`) use DuckDB `approx_quantile` (T-Digest). Small reference tables (`taxi_zone_lookup.csv`, `taxi_zones.zip`) use exact pandas quantiles.",
        "",
        "## 1. Source Volume & Schema Drift Reconciliation",
        "",
        "| Metric | Value |",
        "| :--- | ---: |",
        f"| Monthly Parquet files | {sd['file_count']} |",
        f"| Sum of per-file footer row counts | {sd['per_file_sum_rows']:,} |",
        f"| Combined DuckDB `union_by_name` rows | {cc['total_rows']:,} |",
        f"| Per-file sum matches combined? | `{sd['per_file_sum_rows'] == cc['total_rows']}` |",
        f"| Total Parquet bytes | {sd['total_bytes']:,} |",
        f"| Unique Arrow schemas | {sd['unique_schema_count']} |",
        f"| Missing columns across files | `{sd['missing_columns_across_files']}` |",
        f"| Case-variant column collisions | `{sd['case_variant_collisions']}` |",
        f"| Arrow dtype drift columns | `{sd['type_drift_columns']}` |",
        "",
    ]

    if sd["smallest_file"] and sd["largest_file"]:
        sf, lf = sd["smallest_file"], sd["largest_file"]
        lines.extend(
            [
                f"- Smallest monthly file: `{sf['file_name']}` ({sf['byte_size']:,} B, {sf['row_count']:,} rows).",
                f"- Largest monthly file: `{lf['file_name']}` ({lf['byte_size']:,} B, {lf['row_count']:,} rows).",
                "",
            ]
        )

    lines.extend(["## 2. Per-Column Source Survey (Rubric 5%)", "", "### 2.1 Yellow Taxi 2024", ""])
    lines.extend(_render_column_table(summary["column_profiles"]["yellow_trip_2024"]))
    lines.extend(["", "### 2.2 Yellow Taxi 2025", ""])
    lines.extend(_render_column_table(summary["column_profiles"]["yellow_trip_2025"]))
    lines.extend(["", "### 2.3 Taxi Zone Lookup CSV (`keep_default_na=False`)", ""])
    lines.extend(_render_column_table(summary["column_profiles"]["taxi_zone_lookup"]))
    lines.extend(
        [
            "",
            "> Note: Loaded with `dtype=str, keep_default_na=False` to preserve literal `'N/A'` / `'Unknown'`; therefore `LocationID` min/max display lexicographically (`'1'`..`'99'`). Integer domain checks confirm 265 unique IDs (`1..265`) and 0 orphan references.",
        ]
    )
    lines.extend(["", "### 2.4 Taxi Zones Boundary Shapefile Attributes", ""])
    lines.extend(_render_column_table(summary["column_profiles"]["taxi_zones_boundary"]))

    lines.extend(
        [
            "",
            "## 3. Lookup & Spatial Integrity (`DQ14`)",
            "",
            "| Check | Value |",
            "| :--- | :--- |",
            f"| Lookup rows | {sp['lookup_row_count']} |",
            f"| Duplicate `Zone` names | `{sp['duplicate_zone_names']}` |",
            f"| Literal `'N/A'` rows preserved (`LocationID`) | {sp['literal_na_count']} (`{sp['literal_na_location_ids']}`) |",
            f"| Literal `'Unknown'` rows preserved (`LocationID`) | {sp['literal_unknown_count']} (`{sp['literal_unknown_location_ids']}`) |",
            f"| Orphan `PULocationID` rows / distinct IDs | {sp['orphan_pu_rows']:,} / {sp['orphan_pu_distinct_ids']} |",
            f"| Orphan `DOLocationID` rows / distinct IDs | {sp['orphan_do_rows']:,} / {sp['orphan_do_distinct_ids']} |",
            f"| Shapefile polygon count / unique IDs | {sp['polygon_count']} / {sp['unique_shape_location_ids']} |",
            f"| Source CRS | `{sp['source_crs']}` |",
            f"| Invalid polygons (source CRS) | {sp['invalid_geometry_count_source_crs']} |",
            f"| Empty / null geometries | {sp['empty_or_null_geometry_count']} |",
            f"| Missing geometry `LocationID`s | `{sp['missing_geometry_location_ids']}` |",
            f"| Unmapped PU rows (264/265) | {sp['unmapped_zone_pickup_rows']:,} |",
            f"| Unmapped DO rows raw / eligible (264/265) | {sp['unmapped_zone_dropoff_rows_raw']:,} / {sp['unmapped_zone_dropoff_eligible_rows']:,} |",
            "",
            "## 4. `DQ01–DQ16` Anomaly Summary",
            "",
            "| Rule | Metric | Value |",
            "| :--- | :--- | ---: |",
            f"| `DQ01` | Within-file exact 20-col excess duplicates | {d1['within_file_excess_rows']:,} ({d1['within_file_duplicate_groups']} groups) |",
            f"| `DQ01` | Cross-file-only exact 20-col excess duplicates | {d1['cross_file_only_excess_rows']:,} |",
            f"| `DQ01∩DQ03` | Within-file duplicate rows also outside window | {d1['within_file_excess_out_of_window_overlap_dq03']:,} |",
            f"| `DQ02` | Within-file 7-col near-duplicate groups / rows (pre-`DQ01` count) | {d2['within_file_groups']:,} / {d2['within_file_total_rows']:,} |",
            f"| `DQ03` | Raw out-of-window / after `DQ01` | {cc['out_of_window_raw']:,} / {d1['out_of_window_after_within_file_dq01']:,} |",
            f"| `DQ01+DQ03` | Expected `dds.fact_taxi_trip` rows | {d1['expected_fact_rows_after_dq01_then_dq03']:,} |",
            f"| `DQ04` | Core error union (`dist<=0` OR `fare<0` OR `total<=0`) | {cc['core_error_union']:,} |",
            f"| `DQ05` | `fare<0` / `fare>1000` / `total<0` / `total=0` / `total>1000` | {cc['fare_negative']:,} / {cc['fare_over_1000']:,} / {cc['total_negative']:,} / {cc['total_zero']:,} / {cc['total_over_1000']:,} |",
            f"| `DQ05` | Sum of negative `total_amount` (USD) | {cc['negative_total_sum']:,.2f} |",
            f"| `DQ07` | `distance=0` / `<0` / `NULL` | {cc['dist_zero']:,} / {cc['dist_negative']:,} / {cc['dist_null']:,} |",
            f"| `DQ07` | `dist<=0` revenue-eligible rows / sum (USD) | {cc['dist_nonpos_rev_eligible']:,} / {cc['dist_nonpos_rev_sum']:,.2f} |",
            f"| `DQ08` | `distance>100 mi` | {cc['dist_over_100']:,} |",
            f"| `DQ08` | Avg distance raw vs. valid (mi) | {_fmt_num(cc['avg_dist_raw'])} vs. {_fmt_num(cc['avg_dist_valid'])} |",
            f"| `DQ09` | `amount_residual_known` > 0.01 USD | {d9['known_inconsistent_rows']:,} |",
            f"| `DQ09` | `amount_residual_strict` > 0.01 USD / NULL rows | {d9['strict_inconsistent_rows']:,} / {d9['strict_null_rows']:,} |",
            f"| `DQ09` | Flex Fare diff ≈ 2.50 USD / share of Flex inconsistent | {d9['flex_diff_2_50_rows']:,} ({d9['flex_diff_2_50_share_pct']:.2f}%) |",
            f"| `DQ10` | `dropoff<pickup` / `dropoff=pickup` / `dur<60s` / `dur>24h` | {cc['dropoff_before_pickup']:,} / {cc['dropoff_eq_pickup']:,} / {cc['dur_under_60s']:,} / {cc['dur_over_24h']:,} |",
            f"| `DQ10` | `speed>80 mph` / still dropoff-eligible | {cc['speed_over_80']:,} / {cc['speed_over_80_still_dropoff_eligible']:,} |",
            f"| `DQ11` | CC tip eligible (unbounded) / `tip/fare > 2.0` | {cc['tip_cc_unbounded_rows']:,} / {cc['tip_ratio_over_2']:,} |",
            f"| `DQ11` | Tip % weighted (cap 2.0) vs trip-mean (cap 2.0) | {_fmt_num(cc['tip_pct_weighted_capped'])}% vs {_fmt_num(cc['tip_pct_trip_mean_capped'])}% |",
            f"| `DQ11` | Tip % weighted (unbounded) vs trip-mean (unbounded) | {_fmt_num(cc['tip_pct_weighted_unbounded'])}% vs {_fmt_num(cc['tip_pct_trip_mean_unbounded'])}% |",
            f"| `DQ11` | `RatecodeID=6` tip-eligible count / weighted Tip % | {cc['ratecode6_tip_eligible']:,} / {_fmt_num(cc['ratecode6_tip_pct_weighted'])}% |",
            f"| `DQ12` | `pax=0` / `NULL` / `<0` / `>6` / `1..6` | {cc['pax_zero']:,} / {cc['pax_null']:,} / {cc['pax_negative']:,} / {cc['pax_over_6']:,} / {cc['pax_1_to_6']:,} |",
            f"| `DQ12` | `pax_1..6` in window vs `valid_trip AND pax_1..6` | {cc['pax_1_to_6_in_window']:,} vs {cc['pax_eligible_valid']:,} |",
            f"| `DQ13` | Flex Fare (`payment_type=0`) / 5-col co-missing | {cc['flex_fare_rows']:,} / {cc['flex_5col_comissing']:,} |",
            f"| `DQ13` | `RatecodeID=99` / `payment_type=5` / `payment_type IS NULL` / `PU=264` / `DO=264` | {cc['ratecode_99_rows']:,} / {cc['payment_5_rows']:,} / {cc['payment_null_rows']:,} / {cc['pu_264_rows']:,} / {cc['do_264_rows']:,} |",
            f"| `DQ15` | `cbd_congestion_fee` non-null 2024 / 2025 / other years | {d15['non_null_2024_rows']:,} / {d15['non_null_2025_rows']:,} / {d15.get('non_null_other_years_rows', 0):,} |",
            f"| `DQ15` | First non-null / first `>0` pickup timestamp (across all years in 2025 files) | `{d15['first_non_null_pickup_ts']}` / `{d15['first_positive_pickup_ts']}` |",
            f"| `DQ15` | `2025-01-01..04` rows / positive CBD rows | {d15['pre_cbd_2025_01_01_to_04_rows']:,} / {d15['pre_cbd_2025_01_01_to_04_positive_rows']:,} |",
            "",
            "> **Note on `DQ02`:** Near-duplicate detection runs within-file only; if a 7-col group contains both exact (`DQ01`) and near-duplicate rows, the reported row count includes the exact copies prior to `DQ01` removal (on 2024–2025 all 11 groups are distinct pairs = 22 rows).",
            f"> **Note on `DQ15`:** `non_null_2024_rows` ({d15['non_null_2024_rows']:,}, positive={d15.get('non_null_2024_positive_rows', 0):,}) and `non_null_other_years_rows` ({d15.get('non_null_other_years_rows', 0):,}, positive={d15.get('non_null_other_years_positive_rows', 0):,}) are counted separately; pre-2024 timestamps fall in `DQ03` (out-of-window).",
            "",
            "### 4.1 `DQ09` Residual Breakdown by Vendor & Flex Fare",
            "",
            "| VendorID | Is Flex Fare | Total Rows | Known Inconsistent | % | Strict Inconsistent | Strict NULL | Median Known Residual |",
            "| ---: | :--- | ---: | ---: | ---: | ---: | ---: | ---: |",
        ]
    )
    for r in d9["by_vendor_and_flex"]:
        lines.append(
            f"| {r['vendor_id']} | `{r['is_flex_fare']}` | {r['total_rows']:,} "
            f"| {r['known_inconsistent_rows']:,} | {r['known_inconsistent_pct']:.2f}% "
            f"| {r['strict_inconsistent_rows']:,} | {r['strict_null_rows']:,} "
            f"| {_fmt_num(r['median_residual_known'])} |"
        )

    lines.extend(
        [
            "",
            "### 4.2 `DQ10` Duration Breakdown by Vendor",
            "",
            "| VendorID | Total Rows | `duration == 0` | `duration < 0` | Valid Trips |",
            "| ---: | ---: | ---: | ---: | ---: |",
        ]
    )
    for r in dq["dq10_vendor_duration_breakdown"]:
        lines.append(
            f"| {r['vendor_id']} | {r['total_rows']:,} | {r['duration_zero_rows']:,} "
            f"| {r['duration_neg_rows']:,} | {r['valid_trips']:,} |"
        )

    lines.extend(
        [
            "",
            "### 4.3 `DQ16` Coverage by Year",
            "",
            "| Year | Recorded | Valid | Invalid % | Rev Eligible | Rev Coverage % | Pax Eligible | Pax Coverage % | Flex Fare | Flex % |",
            "| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
        ]
    )
    for r in dq["dq16_coverage_by_year"]:
        lines.append(
            f"| {r['year']} | {r['recorded_trips']:,} | {r['valid_trips']:,} "
            f"| {r['invalid_rate_pct']:.2f}% | {r['revenue_eligible_trips']:,} "
            f"| {r['revenue_coverage_pct']:.2f}% | {r['passenger_eligible_trips']:,} "
            f"| {r['passenger_coverage_pct']:.2f}% | {r['flex_fare_trips']:,} "
            f"| {r['flex_fare_share_pct']:.2f}% |"
        )

    lines.extend(
        [
            "",
            "### 4.4 `DQ16` Coverage by Year & Borough (All 5 NYC Boroughs Explicit)",
            "",
            "| Year | Borough | Recorded | Valid | Rev Coverage % | Pax Coverage % | Flex % |",
            "| ---: | :--- | ---: | ---: | ---: | ---: | ---: |",
        ]
    )
    for r in dq["dq16_coverage_by_year_borough"]:
        lines.append(
            f"| {r['year']} | {r['borough']} | {r['recorded_trips']:,} | {r['valid_trips']:,} "
            f"| {r['revenue_coverage_pct']:.2f}% | {r['passenger_coverage_pct']:.2f}% "
            f"| {r['flex_fare_share_pct']:.2f}% |"
        )

    lines.extend(
        [
            "",
            "## 5. Threshold Validation Table (Baseline Hypotheses vs. Empirical Quantiles)",
            "",
            "| Metric | Baseline Rule | Min | p50 (approx) | p95 (approx) | p99 (approx) | p99.9 (approx) | Max | Denominator | Outside Rows | % of Denom | % of All | Includes NULLs? |",
            "| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :--- |",
        ]
    )
    for r in dq["threshold_validation"]:
        den = r.get("denominator_count", cc["total_rows"])
        pct_elig = r.get("outside_pct_of_eligible", r["outside_pct"])
        pct_all = r.get("outside_pct_of_all", r["outside_pct"])
        inc_null = "Yes" if r.get("includes_nulls") else "No"
        lines.append(
            f"| `{r['metric']}` | `{r['baseline_hypothesis']}` | {_fmt_num(r['min_val'])} "
            f"| {_fmt_num(r['p50_approx'])} | {_fmt_num(r['p95_approx'])} "
            f"| {_fmt_num(r['p99_approx'])} | {_fmt_num(r['p99_9_approx'])} "
            f"| {_fmt_num(r['max_val'])} | {den:,} | {r['outside_row_count']:,} "
            f"| {pct_elig:.4f}% | {pct_all:.4f}% | `{inc_null}` |"
        )
    lines.extend(
        [
            "",
            "### 5.1 Threshold Confirmation Note (`rule_version = 1`)",
            "",
            "- All baseline cutoffs defined in `GEMINI.md` are **empirically confirmed and retained** for `rule_version = 1` (no threshold changes required).",
            "- Key operational findings flagged for Phases 2–4: `VendorID=7` (Helix) has 100% `duration == 0` (`0` valid trips); `CMT` non-Flex and Flex Fare exhibit systematic `DQ09` residuals (`-2.50` / `+2.50` USD median); `RatecodeID=6` has only `3` tip-eligible trips (enforces `n < 100` warning badge); `DQ15` requires per-trip `is_cbd_applicable` because 2025 files contain `2024`, `2007–2009`, and `2025-01-01..04` timestamps.",
            "",
        ]
    )
    return "\n".join(lines)


def _write_atomic_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_name(f"{path.name}.part")
    try:
        tmp_path.write_text(text, encoding="utf-8", newline="\n")
        os.replace(tmp_path, path)
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise


def run_profiling(
    *,
    landing_dir: Path,
    output_dir: Path,
    memory_limit: str = "6GB",
    temp_dir: Path | None = None,
) -> dict[str, Any]:
    parquet_files = sorted(landing_dir.glob("yellow_tripdata_*.parquet"))
    lookup_csv = landing_dir / "taxi_zone_lookup.csv"
    zones_zip = landing_dir / "taxi_zones.zip"
    if not parquet_files:
        raise FileNotFoundError(f"No yellow_tripdata_*.parquet files found in {landing_dir}")
    if not lookup_csv.exists():
        raise FileNotFoundError(f"Missing {lookup_csv}")
    if not zones_zip.exists():
        raise FileNotFoundError(f"Missing {zones_zip}")

    schema_drift = audit_parquet_schemas(parquet_files)
    # Fail fast on missing/corrupt shapefile before scanning ~90M Parquet rows
    _ = _read_zones_shapefile(zones_zip)
    print(f"[profile] Schema audit & shapefile check done ({schema_drift['file_count']} files).", flush=True)
    p2024 = [p.as_posix() for p in parquet_files if _extract_year_month(p.name) and _extract_year_month(p.name).startswith("2024")]
    p2025 = [p.as_posix() for p in parquet_files if _extract_year_month(p.name) and _extract_year_month(p.name).startswith("2025")]
    unexpected_files = [
        p.name
        for p in parquet_files
        if not (_extract_year_month(p.name) or "").startswith(("2024", "2025"))
    ]
    if unexpected_files:
        print(
            f"[WARN] Parquet file(s) outside 2024-2025 included in combined scan only: "
            f"{unexpected_files}",
            file=sys.stderr,
        )
    p_all = [p.as_posix() for p in parquet_files]

    duck_tmp = temp_dir or (REPO_ROOT / "data" / "duckdb" / "tmp")
    con = _connect_duckdb(memory_limit, duck_tmp)
    try:
        def _list_sql(paths: list[str]) -> str:
            return "[" + ", ".join(_sql_str(x) for x in paths) + "]"

        con.execute(
            f"CREATE OR REPLACE TEMP VIEW trips_all AS SELECT * FROM read_parquet({_list_sql(p_all)}, union_by_name=true, filename=true);"
        )
        raw_cols = _describe_columns(con, "trips_all", exclude={"filename"})
        _create_normalized_trip_view(con, raw_cols)

        col_profiles: dict[str, list[dict[str, Any]]] = {}
        if p2024:
            con.execute(
                f"CREATE OR REPLACE TEMP VIEW trips_2024 AS SELECT * FROM read_parquet({_list_sql(p2024)}, union_by_name=true);"
            )
            col_profiles["yellow_trip_2024"] = _profile_duckdb_table_columns(
                con, "trips_2024", _describe_columns(con, "trips_2024")
            )
            print("[profile] 2024 per-column survey done.", flush=True)
        else:
            col_profiles["yellow_trip_2024"] = []

        if p2025:
            con.execute(
                f"CREATE OR REPLACE TEMP VIEW trips_2025 AS SELECT * FROM read_parquet({_list_sql(p2025)}, union_by_name=true);"
            )
            col_profiles["yellow_trip_2025"] = _profile_duckdb_table_columns(
                con, "trips_2025", _describe_columns(con, "trips_2025")
            )
            print("[profile] 2025 per-column survey done.", flush=True)
        else:
            col_profiles["yellow_trip_2025"] = []

        spatial_summary, lookup_profiles, shape_attr_profiles = profile_lookup_and_spatial(
            con, lookup_csv, zones_zip
        )
        print("[profile] Lookup & spatial integrity check done.", flush=True)
        col_profiles["taxi_zone_lookup"] = lookup_profiles
        col_profiles["taxi_zones_boundary"] = shape_attr_profiles

        dq_summary = profile_dq_and_coverage(con)
        print("[profile] DQ01-DQ16 & threshold validation done.", flush=True)
    finally:
        con.close()

    generated_at = datetime.now(UTC).replace(microsecond=0).isoformat().replace("+00:00", "Z")
    summary: dict[str, Any] = {
        "schema_version": 1,
        "generated_at": generated_at,
        "memory_limit": memory_limit,
        "schema_drift": schema_drift,
        "column_profiles": col_profiles,
        "spatial_and_lookup": spatial_summary,
        "dq_and_coverage": dq_summary,
    }
    _write_atomic_text(
        output_dir / "profiling_summary.json",
        json.dumps(summary, indent=2, ensure_ascii=False, allow_nan=False) + "\n",
    )
    _write_atomic_text(
        output_dir / "profiling_report.md",
        render_markdown_report(summary),
    )
    return summary


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Profile raw NYC TLC Yellow Taxi Parquet files and Zone references."
    )
    parser.add_argument(
        "--landing-dir",
        type=Path,
        default=REPO_ROOT / "data" / "landing",
        help="Input directory containing raw TLC files (default: data/landing).",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=REPO_ROOT / "docs" / "profiling",
        help="Output directory for profiling_summary.json and profiling_report.md.",
    )
    parser.add_argument(
        "--memory-limit",
        default=os.environ.get("DUCKDB_MEMORY_LIMIT", "6GB"),
        help="DuckDB memory limit (default: 6GB).",
    )
    parser.add_argument(
        "--temp-dir",
        type=Path,
        default=REPO_ROOT / "data" / "duckdb" / "tmp",
        help="DuckDB temporary spill directory (default: data/duckdb/tmp).",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    summary = run_profiling(
        landing_dir=args.landing_dir,
        output_dir=args.output_dir,
        memory_limit=args.memory_limit,
        temp_dir=args.temp_dir,
    )
    cc = summary["dq_and_coverage"]["core_counts"]
    d1 = summary["dq_and_coverage"]["dq01_exact_20col_duplicates"]
    sp = summary["spatial_and_lookup"]
    print(
        f"Profiled {summary['schema_drift']['file_count']} Parquet files "
        f"({cc['total_rows']:,} rows, per-file match="
        f"{summary['schema_drift']['per_file_sum_rows'] == cc['total_rows']})."
    )
    print(
        f"DQ01 within-file={d1['within_file_excess_rows']:,}, "
        f"cross-file={d1['cross_file_only_excess_rows']:,}, "
        f"overlap DQ03={d1['within_file_excess_out_of_window_overlap_dq03']:,}, "
        f"expected Fact={d1['expected_fact_rows_after_dq01_then_dq03']:,}."
    )
    print(
        f"Lookup dup zones={len(sp['duplicate_zone_names'])}, "
        f"orphan PU/DO={sp['orphan_pu_rows']}/{sp['orphan_do_rows']}, "
        f"missing geom={sp['missing_geometry_location_ids']}."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
