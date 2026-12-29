"""Unit tests for transformers.clean_stage (schema unification, DQ01-DQ15, flags, precedence)."""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from custom.dw_config import connect_duckdb
from custom.init_duckdb import init_duckdb
from transformers.clean_stage import (
    build_clean_stage_table,
    build_dq01_duplicate_log_sql,
    build_raw_insert_sql,
)


def _base_row(**overrides: object) -> dict[str, object]:
    row: dict[str, object] = {
        "VendorID": 2,
        "tpep_pickup_datetime": datetime(2024, 6, 15, 10, 0, 0),
        "tpep_dropoff_datetime": datetime(2024, 6, 15, 10, 10, 0),
        "passenger_count": 2,
        "trip_distance": 3.0,
        "RatecodeID": 1,
        "store_and_fwd_flag": "N",
        "PULocationID": 132,
        "DOLocationID": 161,
        "payment_type": 1,
        "fare_amount": 15.0,
        "extra": 1.0,
        "mta_tax": 0.5,
        "tip_amount": 3.0,
        "tolls_amount": 0.0,
        "improvement_surcharge": 1.0,
        "total_amount": 23.0,
        "congestion_surcharge": 2.5,
        "Airport_fee": 0.0,
    }
    row.update(overrides)
    return row


def _write_parquet(
    path: Path,
    rows: list[dict[str, object]],
    *,
    include_cbd: bool = False,
    lowercase_airport: bool = False,
) -> Path:
    cols = [
        ("VendorID", pa.int32()),
        ("tpep_pickup_datetime", pa.timestamp("us")),
        ("tpep_dropoff_datetime", pa.timestamp("us")),
        ("passenger_count", pa.int64()),
        ("trip_distance", pa.float64()),
        ("RatecodeID", pa.int64()),
        ("store_and_fwd_flag", pa.string()),
        ("PULocationID", pa.int32()),
        ("DOLocationID", pa.int32()),
        ("payment_type", pa.int64()),
        ("fare_amount", pa.float64()),
        ("extra", pa.float64()),
        ("mta_tax", pa.float64()),
        ("tip_amount", pa.float64()),
        ("tolls_amount", pa.float64()),
        ("improvement_surcharge", pa.float64()),
        ("total_amount", pa.float64()),
        ("congestion_surcharge", pa.float64()),
        ("airport_fee" if lowercase_airport else "Airport_fee", pa.float64()),
    ]
    if include_cbd:
        cols.append(("cbd_congestion_fee", pa.float64()))

    arrays: dict[str, list[object]] = {}
    for name, _ in cols:
        if name == "airport_fee":
            arrays[name] = [r.get("airport_fee", r.get("Airport_fee")) for r in rows]
        else:
            arrays[name] = [r.get(name) for r in rows]

    table = pa.table(arrays, schema=pa.schema(cols))
    pq.write_table(table, path)
    return path


def _run_stage_sql(
    tmp_path: Path,
    files: list[tuple[int, Path]],
) -> tuple[list[dict[str, object]], list[dict[str, object]], int]:
    db_path = tmp_path / "test.duckdb"
    temp_dir = tmp_path / "tmp"
    init_duckdb(db_path=db_path, temp_dir=temp_dir)
    con = connect_duckdb(db_path, temp_dir=temp_dir)
    try:
        for fid, fpath in files:
            con.execute(build_raw_insert_sql(fpath, fid, "LOAD_TEST"))
            con.execute(build_dq01_duplicate_log_sql(fid, "LOAD_TEST"))
        build_clean_stage_table(con, [fid for fid, _ in files])

        clean_cur = con.execute(
            "SELECT * FROM stage.clean_trip ORDER BY source_file_id, source_row_number"
        )
        clean_cols = [d[0] for d in clean_cur.description]
        clean_rows = [dict(zip(clean_cols, r, strict=True)) for r in clean_cur.fetchall()]

        dup_cur = con.execute(
            "SELECT * FROM audit.duplicate_log ORDER BY source_file_id, source_row_number"
        )
        dup_cols = [d[0] for d in dup_cur.description]
        dup_rows = [dict(zip(dup_cols, r, strict=True)) for r in dup_cur.fetchall()]

        raw_count = int(con.execute("SELECT COUNT(*) FROM stage.yellow_trip").fetchone()[0])
    finally:
        con.close()
    return clean_rows, dup_rows, raw_count


def test_dq_rules_flags_residuals_and_precedence(tmp_path: Path) -> None:
    rows_2024 = [
        # 1: Clean trip
        _base_row(),
        # 2: DQ07 distance = 0 (invalid trip, revenue eligible)
        _base_row(tpep_pickup_datetime=datetime(2024, 6, 15, 10, 1, 0),
                  tpep_dropoff_datetime=datetime(2024, 6, 15, 10, 11, 0),
                  trip_distance=0.0),
        # 3: Flex Fare co-missing (DQ13 + DQ09 strict=NULL, known=2.50)
        _base_row(tpep_pickup_datetime=datetime(2024, 6, 15, 10, 2, 0),
                  tpep_dropoff_datetime=datetime(2024, 6, 15, 10, 12, 0),
                  payment_type=0, passenger_count=None, RatecodeID=None,
                  store_and_fwd_flag=None, congestion_surcharge=None, Airport_fee=None,
                  extra=0.0, mta_tax=0.5, tip_amount=0.0, tolls_amount=0.0,
                  improvement_surcharge=1.0, fare_amount=10.0, total_amount=14.0),
        # 4: Dispute negative total & negative fare (DQ05 + DQ06)
        _base_row(tpep_pickup_datetime=datetime(2024, 6, 15, 10, 3, 0),
                  tpep_dropoff_datetime=datetime(2024, 6, 15, 10, 13, 0),
                  payment_type=4, fare_amount=-10.0, total_amount=-15.0),
        # 5: Over cap + distance outlier (DQ05 + DQ08)
        _base_row(tpep_pickup_datetime=datetime(2024, 6, 15, 10, 4, 0),
                  tpep_dropoff_datetime=datetime(2024, 6, 15, 11, 4, 0),
                  trip_distance=120.0, fare_amount=900.0, total_amount=1200.0),
        # 6: pax=8 + dropoff < pickup (DQ12 + DQ10)
        _base_row(tpep_pickup_datetime=datetime(2024, 6, 15, 10, 20, 0),
                  tpep_dropoff_datetime=datetime(2024, 6, 15, 10, 10, 0),
                  passenger_count=8),
        # 7: Speed > 80 mph still dropoff_eligible (DQ10 separation)
        _base_row(tpep_pickup_datetime=datetime(2024, 6, 15, 10, 5, 0),
                  tpep_dropoff_datetime=datetime(2024, 6, 15, 10, 10, 0),
                  trip_distance=10.0),
        # 8 & 9: DQ01 exact duplicate with NULL + (-0.0 vs 0.0)
        _base_row(tpep_pickup_datetime=datetime(2024, 6, 15, 10, 6, 0),
                  tpep_dropoff_datetime=datetime(2024, 6, 15, 10, 16, 0),
                  passenger_count=None, tolls_amount=0.0),
        _base_row(tpep_pickup_datetime=datetime(2024, 6, 15, 10, 6, 0),
                  tpep_dropoff_datetime=datetime(2024, 6, 15, 10, 16, 0),
                  passenger_count=None, tolls_amount=-0.0),
        # 10 & 11: DQ01 ∩ DQ03 (out-of-window duplicate pair: 1 dup logged, 1 DQ03 excluded)
        _base_row(tpep_pickup_datetime=datetime(2023, 12, 31, 23, 50, 0),
                  tpep_dropoff_datetime=datetime(2023, 12, 31, 23, 59, 0)),
        _base_row(tpep_pickup_datetime=datetime(2023, 12, 31, 23, 50, 0),
                  tpep_dropoff_datetime=datetime(2023, 12, 31, 23, 59, 0)),
        # 12 & 13: DQ02 7-col near-duplicate (different trip_distance)
        _base_row(tpep_pickup_datetime=datetime(2024, 6, 15, 10, 7, 0),
                  tpep_dropoff_datetime=datetime(2024, 6, 15, 10, 17, 0),
                  trip_distance=2.1),
        _base_row(tpep_pickup_datetime=datetime(2024, 6, 15, 10, 7, 0),
                  tpep_dropoff_datetime=datetime(2024, 6, 15, 10, 17, 0),
                  trip_distance=2.2),
        # 14: DQ13 source Unknown codes (99, 5, 264) + non-CBD inconsistent total
        _base_row(tpep_pickup_datetime=datetime(2024, 6, 15, 10, 8, 0),
                  tpep_dropoff_datetime=datetime(2024, 6, 15, 10, 18, 0),
                  RatecodeID=99, payment_type=5, PULocationID=264, DOLocationID=265,
                  total_amount=24.0),
        # 15: DQ11 tip ratio > 2.0 (excluded from tip_eligible)
        _base_row(tpep_pickup_datetime=datetime(2024, 6, 15, 10, 9, 0),
                  tpep_dropoff_datetime=datetime(2024, 6, 15, 10, 19, 0),
                  fare_amount=10.0, tip_amount=25.0, total_amount=40.0),
        # 16: DQ06 No Charge with valid fare/total
        _base_row(tpep_pickup_datetime=datetime(2024, 6, 15, 10, 11, 0),
                  tpep_dropoff_datetime=datetime(2024, 6, 15, 10, 21, 0),
                  payment_type=3),
        # 17: Zero total (not negative flag, still NEGATIVE_OR_ZERO_TOTAL)
        _base_row(tpep_pickup_datetime=datetime(2024, 6, 15, 10, 12, 0),
                  tpep_dropoff_datetime=datetime(2024, 6, 15, 10, 22, 0),
                  fare_amount=0.0, extra=0.0, mta_tax=0.0, tip_amount=0.0,
                  tolls_amount=0.0, improvement_surcharge=0.0,
                  congestion_surcharge=0.0, Airport_fee=0.0, total_amount=0.0),
    ]
    p2024 = _write_parquet(
        tmp_path / "yellow_tripdata_2024-06.parquet",
        rows_2024,
        include_cbd=False,
        lowercase_airport=True,
    )

    clean_rows, dup_rows, raw_count = _run_stage_sql(tmp_path, [(202406, p2024)])
    by_row = {int(r["source_row_number"]): r for r in clean_rows}

    assert raw_count == 17
    assert len(dup_rows) == 2  # rows 9 and 11
    assert [(d["source_row_number"], d["kept_source_row_number"]) for d in dup_rows] == [
        (9, 8),
        (11, 10),
    ]
    # Mutually exclusive partition: 17 = 14 clean + 2 dup_log + 1 out_of_window_after_DQ01 (row 10)
    assert len(clean_rows) == 14

    # 1: Clean
    r1 = by_row[1]
    assert r1["primary_dq_reason"] == "CLEAN"
    assert r1["is_invalid_trip"] == 0
    assert r1["quality_issue_count"] == 0
    assert r1["valid_trip_count"] == 1
    assert r1["tip_eligible_count"] == 1
    assert r1["trip_tip_pct"] == Decimal("20.0000")
    assert r1["amount_residual_strict"] == Decimal("0.00")
    assert r1["is_cbd_applicable"] == 0
    assert r1["cbd_congestion_fee"] is None
    assert r1["airport_fee"] == Decimal("0.00")  # lowercase coalesced

    # 2: DQ07 distance=0
    r2 = by_row[2]
    assert r2["is_distance_nonpositive"] == 1
    assert r2["valid_trip_count"] == 0
    assert r2["speed_eligible_count"] == 0
    assert r2["revenue_eligible_count"] == 1
    assert r2["primary_dq_reason"] == "DISTANCE_NONPOSITIVE"

    # 3: Flex Fare DQ13 + DQ09
    r3 = by_row[3]
    assert r3["is_flex_fare"] == 1
    assert r3["is_fee_component_missing"] == 1
    assert r3["amount_residual_strict"] is None
    assert r3["amount_residual_known"] == Decimal("2.50")
    assert r3["is_total_inconsistent"] is None
    assert r3["quality_issue_count"] == 2  # pax unknown + fee missing (NULL residual excluded)
    assert r3["passenger_eligible_count"] == 0
    assert r3["revenue_eligible_count"] == 1

    # 4: Dispute negative total
    r4 = by_row[4]
    assert r4["is_negative_fare"] == 1
    assert r4["is_negative_total"] == 1
    assert r4["revenue_eligible_count"] == 0
    assert r4["primary_dq_reason"] == "NEGATIVE_OR_ZERO_TOTAL"

    # 5: Over cap + distance outlier
    r5 = by_row[5]
    assert r5["is_amount_over_cap"] == 1
    assert r5["is_distance_outlier"] == 1
    assert r5["revenue_eligible_count"] == 0
    assert r5["primary_dq_reason"] == "AMOUNT_OVER_CAP"

    # 6: pax=8 + dropoff < pickup
    r6 = by_row[6]
    assert r6["is_duration_invalid"] == 1
    assert r6["is_passenger_unknown"] == 1
    assert r6["dropoff_eligible_count"] == 0
    assert r6["primary_dq_reason"] == "DURATION_INVALID"

    # 7: Speed > 80 mph still dropoff_eligible
    r7 = by_row[7]
    assert r7["valid_trip_count"] == 1
    assert r7["is_invalid_trip"] == 0
    assert r7["is_speed_outlier"] == 1
    assert r7["speed_eligible_count"] == 0
    assert r7["dropoff_eligible_count"] == 1
    assert r7["primary_dq_reason"] == "SPEED_OUTLIER"

    # 8: Kept DQ01 row (row 9 logged as dup)
    assert 8 in by_row and 9 not in by_row
    # 10 & 11: Both excluded from clean_trip (11 in dup_log, 10 out of window)
    assert 10 not in by_row and 11 not in by_row

    # 12 & 13: DQ02 near-dup
    assert by_row[12]["is_suspected_duplicate"] == 1
    assert by_row[13]["is_suspected_duplicate"] == 1
    assert by_row[12]["primary_dq_reason"] == "SUSPECTED_DUPLICATE"

    # 14: Source Unknown codes preserved + inconsistent residual
    r14 = by_row[14]
    assert r14["RatecodeID"] == 99
    assert r14["payment_type"] == 5
    assert r14["PULocationID"] == 264
    assert r14["DOLocationID"] == 265
    assert r14["is_pickup_mappable"] == 0
    assert r14["is_dropoff_mappable"] == 0
    assert r14["pickup_eligible_count"] == 1
    assert r14["dropoff_eligible_count"] == 1
    assert r14["is_total_inconsistent"] == 1
    assert r14["amount_residual_strict"] == Decimal("1.00")
    assert r14["primary_dq_reason"] == "TOTAL_INCONSISTENT"

    # 15: DQ11 tip ratio > 2.0
    assert by_row[15]["tip_eligible_count"] == 0
    assert by_row[15]["trip_tip_pct"] is None

    # 16: DQ06 No Charge
    assert by_row[16]["valid_trip_count"] == 1
    assert by_row[16]["revenue_eligible_count"] == 0

    # 17: Zero total
    assert by_row[17]["is_negative_total"] == 0
    assert by_row[17]["valid_trip_count"] == 0
    assert by_row[17]["primary_dq_reason"] == "NEGATIVE_OR_ZERO_TOTAL"


def test_dq15_per_trip_cbd_applicability_and_ex_cbd(tmp_path: Path) -> None:
    rows_2025 = [
        # Pre-CBD date inside 2025 file: NULL cbd must NOT trigger fee_component_missing
        _base_row(
            tpep_pickup_datetime=datetime(2025, 1, 3, 12, 0, 0),
            tpep_dropoff_datetime=datetime(2025, 1, 3, 12, 10, 0),
            cbd_congestion_fee=None,
        ),
        # On/after CBD start with NULL cbd: DOES trigger is_fee_component_missing=1
        _base_row(
            tpep_pickup_datetime=datetime(2025, 1, 5, 0, 0, 0),
            tpep_dropoff_datetime=datetime(2025, 1, 5, 0, 10, 0),
            cbd_congestion_fee=None,
        ),
        # Active CBD fee 0.75: total_amount_ex_cbd subtracts 0.75
        _base_row(
            tpep_pickup_datetime=datetime(2025, 1, 6, 8, 0, 0),
            tpep_dropoff_datetime=datetime(2025, 1, 6, 8, 10, 0),
            cbd_congestion_fee=0.75,
            total_amount=23.75,
        ),
    ]
    p2025 = _write_parquet(
        tmp_path / "yellow_tripdata_2025-01.parquet",
        rows_2025,
        include_cbd=True,
    )
    clean_rows, _, _ = _run_stage_sql(tmp_path, [(202501, p2025)])
    r1, r2, r3 = clean_rows

    assert r1["is_cbd_applicable"] == 0
    assert r1["is_fee_component_missing"] == 0
    assert r1["is_total_inconsistent"] == 0
    assert r1["primary_dq_reason"] == "CLEAN"

    assert r2["is_cbd_applicable"] == 1
    assert r2["is_fee_component_missing"] == 1
    # Strict residual stays well-defined when only cbd_congestion_fee is missing.
    assert r2["is_total_inconsistent"] == 0
    assert r2["primary_dq_reason"] == "FEE_COMPONENT_MISSING"

    assert r3["is_cbd_applicable"] == 1
    assert r3["is_fee_component_missing"] == 0
    assert r3["cbd_congestion_fee"] == Decimal("0.75")
    assert r3["total_amount_ex_cbd"] == Decimal("23.00")
    assert r3["amount_residual_strict"] == Decimal("0.00")
    assert r3["primary_dq_reason"] == "CLEAN"
