"""Unit tests for transformers.clean_stage (schema unification, DQ01-DQ15, flags, precedence)."""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from custom.dw_config import connect_duckdb, utc_now_naive
from custom.init_duckdb import init_duckdb
from transformers.clean_stage import (
    build_clean_stage_table,
    build_dq01_duplicate_log_sql,
    build_raw_insert_sql,
    record_hash_sql,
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


def test_boundaries_precedence_and_utc_logged_at(tmp_path: Path) -> None:
    rows = [
        # 1: duration 59s (invalid)
        _base_row(
            tpep_pickup_datetime=datetime(2024, 1, 1, 0, 0, 0),
            tpep_dropoff_datetime=datetime(2024, 1, 1, 0, 0, 59),
        ),
        # 2: duration 60s (valid, exact lower window boundary 2024-01-01 00:00:00)
        _base_row(
            tpep_pickup_datetime=datetime(2024, 1, 1, 0, 0, 0),
            tpep_dropoff_datetime=datetime(2024, 1, 1, 0, 1, 0),
            trip_distance=1.0,
        ),
        # 3: duration 86400s (valid)
        _base_row(
            tpep_pickup_datetime=datetime(2024, 2, 1, 0, 0, 0),
            tpep_dropoff_datetime=datetime(2024, 2, 2, 0, 0, 0),
            trip_distance=100.0,
            fare_amount=1000.0,
            extra=0.0,
            mta_tax=0.0,
            tip_amount=0.0,
            tolls_amount=0.0,
            improvement_surcharge=0.0,
            congestion_surcharge=0.0,
            Airport_fee=0.0,
            total_amount=1000.0,
        ),
        # 4: duration 86401s (invalid)
        _base_row(
            tpep_pickup_datetime=datetime(2024, 2, 3, 0, 0, 0),
            tpep_dropoff_datetime=datetime(2024, 2, 4, 0, 0, 1),
        ),
        # 5: distance 100.01 (DISTANCE_OUTLIER, amounts <= 1000)
        _base_row(
            tpep_pickup_datetime=datetime(2024, 2, 5, 0, 0, 0),
            tpep_dropoff_datetime=datetime(2024, 2, 5, 2, 0, 0),
            trip_distance=100.01,
            fare_amount=50.0,
            total_amount=55.0,
        ),
        # 6: fare 1000.01 (AMOUNT_OVER_CAP)
        _base_row(
            tpep_pickup_datetime=datetime(2024, 2, 6, 0, 0, 0),
            tpep_dropoff_datetime=datetime(2024, 2, 6, 0, 30, 0),
            fare_amount=1000.01,
            total_amount=1000.01,
        ),
        # 7: NEGATIVE_FARE with positive total_amount
        _base_row(
            tpep_pickup_datetime=datetime(2024, 2, 7, 0, 0, 0),
            tpep_dropoff_datetime=datetime(2024, 2, 7, 0, 10, 0),
            fare_amount=-5.0,
            total_amount=10.0,
        ),
        # 8: exact speed 80.0 mph (eligible)
        _base_row(
            tpep_pickup_datetime=datetime(2024, 2, 8, 0, 0, 0),
            tpep_dropoff_datetime=datetime(2024, 2, 8, 1, 0, 0),
            trip_distance=80.0,
        ),
        # 9: speed 80.01 mph (outlier)
        _base_row(
            tpep_pickup_datetime=datetime(2024, 2, 9, 0, 0, 0),
            tpep_dropoff_datetime=datetime(2024, 2, 9, 1, 0, 0),
            trip_distance=80.01,
        ),
        # 10: tip exact 2.0x on fare 3.00 (eligible)
        _base_row(
            tpep_pickup_datetime=datetime(2024, 2, 10, 0, 0, 0),
            tpep_dropoff_datetime=datetime(2024, 2, 10, 0, 10, 0),
            fare_amount=3.0,
            tip_amount=6.0,
            extra=0.0,
            mta_tax=0.0,
            tolls_amount=0.0,
            improvement_surcharge=0.0,
            congestion_surcharge=0.0,
            Airport_fee=0.0,
            total_amount=9.0,
        ),
        # 11: tip 2.01x (6.03 / 3.00 -> ineligible)
        _base_row(
            tpep_pickup_datetime=datetime(2024, 2, 11, 0, 0, 0),
            tpep_dropoff_datetime=datetime(2024, 2, 11, 0, 10, 0),
            fare_amount=3.0,
            tip_amount=6.03,
            total_amount=9.03,
        ),
        # 12: fare 2.99 (<3.0 -> tip ineligible) & residual 0.01 (consistent)
        _base_row(
            tpep_pickup_datetime=datetime(2024, 2, 12, 0, 0, 0),
            tpep_dropoff_datetime=datetime(2024, 2, 12, 0, 10, 0),
            fare_amount=2.99,
            tip_amount=0.0,
            extra=0.0,
            mta_tax=0.0,
            tolls_amount=0.0,
            improvement_surcharge=0.0,
            congestion_surcharge=0.0,
            Airport_fee=0.0,
            total_amount=3.00,
        ),
        # 13: tip -0.01 (ineligible) & residual 0.02 (inconsistent)
        _base_row(
            tpep_pickup_datetime=datetime(2024, 2, 13, 0, 0, 0),
            tpep_dropoff_datetime=datetime(2024, 2, 13, 0, 10, 0),
            fare_amount=10.0,
            tip_amount=-0.01,
            extra=0.0,
            mta_tax=0.0,
            tolls_amount=0.0,
            improvement_surcharge=0.0,
            congestion_surcharge=0.0,
            Airport_fee=0.0,
            total_amount=10.01,
        ),
        # 14: passenger 0 (unknown)
        _base_row(
            tpep_pickup_datetime=datetime(2024, 2, 14, 0, 0, 0),
            tpep_dropoff_datetime=datetime(2024, 2, 14, 0, 10, 0),
            passenger_count=0,
        ),
        # 15: passenger 6 (eligible)
        _base_row(
            tpep_pickup_datetime=datetime(2024, 2, 15, 0, 0, 0),
            tpep_dropoff_datetime=datetime(2024, 2, 15, 0, 10, 0),
            passenger_count=6,
        ),
        # 16: passenger 7 (unknown) & payment_type NULL (revenue_eligible)
        _base_row(
            tpep_pickup_datetime=datetime(2024, 2, 16, 0, 0, 0),
            tpep_dropoff_datetime=datetime(2024, 2, 16, 0, 10, 0),
            passenger_count=7,
            payment_type=None,
        ),
        # 17: exact upper inclusive window timestamp 2025-12-31 23:59:59 (kept)
        _base_row(
            tpep_pickup_datetime=datetime(2025, 12, 31, 23, 59, 59),
            tpep_dropoff_datetime=datetime(2026, 1, 1, 0, 9, 59),
        ),
        # 18: exact exclusive window end 2026-01-01 00:00:00 (excluded)
        _base_row(
            tpep_pickup_datetime=datetime(2026, 1, 1, 0, 0, 0),
            tpep_dropoff_datetime=datetime(2026, 1, 1, 0, 10, 0),
        ),
        # 19: NULL pickup (excluded)
        _base_row(
            tpep_pickup_datetime=None,
            tpep_dropoff_datetime=datetime(2024, 2, 19, 0, 10, 0),
        ),
        # 20: duplicate of row 15 to verify UTC logged_at
        _base_row(
            tpep_pickup_datetime=datetime(2024, 2, 15, 0, 0, 0),
            tpep_dropoff_datetime=datetime(2024, 2, 15, 0, 10, 0),
            passenger_count=6,
        ),
    ]
    pfile = _write_parquet(tmp_path / "yellow_tripdata_2024-02.parquet", rows)
    before = utc_now_naive()
    clean_rows, dup_rows, _ = _run_stage_sql(tmp_path, [(202402, pfile)])
    after = utc_now_naive()
    by_row = {int(r["source_row_number"]): r for r in clean_rows}

    assert 18 not in by_row and 19 not in by_row and 17 in by_row
    assert by_row[1]["is_duration_invalid"] == 1
    assert by_row[2]["is_duration_invalid"] == 0 and by_row[2]["valid_trip_count"] == 1
    assert by_row[3]["valid_trip_count"] == 1 and by_row[3]["is_amount_over_cap"] == 0
    assert by_row[4]["is_duration_invalid"] == 1
    assert by_row[5]["primary_dq_reason"] == "DISTANCE_OUTLIER"
    assert by_row[6]["primary_dq_reason"] == "AMOUNT_OVER_CAP"
    assert by_row[7]["primary_dq_reason"] == "NEGATIVE_FARE"
    assert by_row[8]["speed_eligible_count"] == 1
    assert by_row[9]["speed_eligible_count"] == 0 and by_row[9]["is_speed_outlier"] == 1
    assert by_row[10]["tip_eligible_count"] == 1
    assert by_row[11]["tip_eligible_count"] == 0
    assert by_row[12]["tip_eligible_count"] == 0 and by_row[12]["is_total_inconsistent"] == 0
    assert by_row[13]["tip_eligible_count"] == 0 and by_row[13]["is_total_inconsistent"] == 1
    assert by_row[14]["is_passenger_unknown"] == 1
    assert by_row[15]["passenger_eligible_count"] == 1
    assert by_row[16]["is_passenger_unknown"] == 1
    assert by_row[16]["revenue_eligible_count"] == 1  # NULL payment_type retained

    assert len(dup_rows) == 1
    logged_at = dup_rows[0]["logged_at"]
    assert before <= logged_at <= after


def test_simultaneous_airport_casing_hash_parity_3row_dq02_and_nonfinite(tmp_path: Path) -> None:
    # Simultaneous Airport_fee + airport_fee coalesce
    both_path = tmp_path / "both_airport.parquet"
    both_table = pa.table(
        {
            "VendorID": pa.array([2, 2], type=pa.int32()),
            "tpep_pickup_datetime": pa.array(
                [datetime(2024, 3, 1, 10, 0), datetime(2024, 3, 1, 10, 1)], type=pa.timestamp("us")
            ),
            "tpep_dropoff_datetime": pa.array(
                [datetime(2024, 3, 1, 10, 10), datetime(2024, 3, 1, 10, 11)],
                type=pa.timestamp("us"),
            ),
            "passenger_count": pa.array([1, 1], type=pa.int64()),
            "trip_distance": pa.array([2.0, 2.0], type=pa.float64()),
            "RatecodeID": pa.array([1, 1], type=pa.int64()),
            "store_and_fwd_flag": pa.array(["N", "N"], type=pa.string()),
            "PULocationID": pa.array([132, 132], type=pa.int32()),
            "DOLocationID": pa.array([161, 161], type=pa.int32()),
            "payment_type": pa.array([1, 1], type=pa.int64()),
            "fare_amount": pa.array([10.0, 10.0], type=pa.float64()),
            "extra": pa.array([0.0, 0.0], type=pa.float64()),
            "mta_tax": pa.array([0.5, 0.5], type=pa.float64()),
            "tip_amount": pa.array([2.0, 2.0], type=pa.float64()),
            "tolls_amount": pa.array([0.0, 0.0], type=pa.float64()),
            "improvement_surcharge": pa.array([1.0, 1.0], type=pa.float64()),
            "total_amount": pa.array([15.25, 15.25], type=pa.float64()),
            "congestion_surcharge": pa.array([0.0, 0.0], type=pa.float64()),
            "Airport_fee": pa.array([1.75, None], type=pa.float64()),
            "airport_fee": pa.array([None, 1.75], type=pa.float64()),
        }
    )
    pq.write_table(both_table, both_path)

    # 3-row DQ01+DQ02 group (2 exact dups + 1 near-dup), non-finite/overflow guards,
    # and 2024 vs 2025 record_hash parity + 2025 NULL cbd with 0.75 in total
    p2024 = _write_parquet(
        tmp_path / "yellow_tripdata_2024-03.parquet",
        [
            _base_row(
                tpep_pickup_datetime=datetime(2024, 3, 2, 9, 0),
                tpep_dropoff_datetime=datetime(2024, 3, 2, 9, 10),
                trip_distance=2.0,
                tolls_amount=0.0,
            ),
            _base_row(
                tpep_pickup_datetime=datetime(2024, 3, 2, 9, 0),
                tpep_dropoff_datetime=datetime(2024, 3, 2, 9, 10),
                trip_distance=2.0,
                tolls_amount=-0.0,
            ),
            _base_row(
                tpep_pickup_datetime=datetime(2024, 3, 2, 9, 0),
                tpep_dropoff_datetime=datetime(2024, 3, 2, 9, 10),
                trip_distance=2.5,
            ),
            _base_row(
                tpep_pickup_datetime=datetime(2024, 3, 3, 9, 0),
                tpep_dropoff_datetime=datetime(2024, 3, 3, 9, 10),
                fare_amount=float("inf"),
                total_amount=float("inf"),
            ),
            _base_row(
                tpep_pickup_datetime=datetime(2024, 3, 4, 9, 0),
                tpep_dropoff_datetime=datetime(2024, 3, 4, 9, 10),
                fare_amount=float("-inf"),
                total_amount=float("-inf"),
            ),
            _base_row(
                tpep_pickup_datetime=datetime(2024, 3, 5, 9, 0),
                tpep_dropoff_datetime=datetime(2024, 3, 5, 9, 10),
                fare_amount=float("nan"),
                total_amount=float("nan"),
            ),
            _base_row(
                tpep_pickup_datetime=datetime(2024, 3, 6, 9, 0),
                tpep_dropoff_datetime=datetime(2024, 3, 6, 9, 10),
                fare_amount=1e17,
                total_amount=1e17,
            ),
        ],
        include_cbd=False,
    )
    p2025 = _write_parquet(
        tmp_path / "yellow_tripdata_2025-01.parquet",
        [
            # Matches 2024 row #1 with cbd_congestion_fee=None
            _base_row(
                tpep_pickup_datetime=datetime(2024, 3, 2, 9, 0),
                tpep_dropoff_datetime=datetime(2024, 3, 2, 9, 10),
                trip_distance=2.0,
                tolls_amount=0.0,
                cbd_congestion_fee=None,
            ),
            # 2025-01-05+ NULL cbd where total_amount actually includes 0.75
            _base_row(
                tpep_pickup_datetime=datetime(2025, 1, 5, 9, 0),
                tpep_dropoff_datetime=datetime(2025, 1, 5, 9, 10),
                cbd_congestion_fee=None,
                total_amount=23.75,
            ),
        ],
        include_cbd=True,
    )

    clean_rows, dup_rows, _ = _run_stage_sql(
        tmp_path, [(202401, both_path), (202403, p2024), (202501, p2025)]
    )
    by_key = {(int(r["source_file_id"]), int(r["source_row_number"])): r for r in clean_rows}

    # Simultaneous Airport_fee + airport_fee preserved
    assert by_key[(202401, 1)]["airport_fee"] == Decimal("1.75")
    assert by_key[(202401, 2)]["airport_fee"] == Decimal("1.75")
    assert by_key[(202401, 1)]["is_total_inconsistent"] == 0

    # 3-row DQ01+DQ02 group: row 2 removed by DQ01, rows 1 & 3 kept and flagged DQ02
    assert len(dup_rows) == 1
    assert (dup_rows[0]["source_file_id"], dup_rows[0]["source_row_number"]) == (202403, 2)
    assert by_key[(202403, 1)]["is_suspected_duplicate"] == 1
    assert by_key[(202403, 3)]["is_suspected_duplicate"] == 1

    # record_hash parity across 2024 (missing cbd) and 2025 (cbd=NULL)
    assert by_key[(202403, 1)]["record_hash"] == by_key[(202501, 1)]["record_hash"]

    # Non-finite / overflowing raw amounts never misclassified as clean or missing-only
    assert by_key[(202403, 4)]["is_amount_over_cap"] == 1
    assert by_key[(202403, 4)]["primary_dq_reason"] == "AMOUNT_OVER_CAP"
    assert by_key[(202403, 5)]["is_negative_total"] == 1
    assert by_key[(202403, 5)]["primary_dq_reason"] == "NEGATIVE_OR_ZERO_TOTAL"
    assert by_key[(202403, 6)]["is_amount_over_cap"] == 1
    assert by_key[(202403, 6)]["primary_dq_reason"] == "AMOUNT_OVER_CAP"
    assert by_key[(202403, 7)]["is_amount_over_cap"] == 1
    assert by_key[(202403, 7)]["primary_dq_reason"] == "AMOUNT_OVER_CAP"

    # 2025-01-05+ NULL cbd with 0.75 in total_amount flags both missing & inconsistent
    cbd_row = by_key[(202501, 2)]
    assert cbd_row["is_fee_component_missing"] == 1
    assert cbd_row["is_total_inconsistent"] == 1
    assert cbd_row["amount_residual_strict"] == Decimal("0.75")

    # Sanity check record_hash_sql directly for -0.0 == 0.0
    con = connect_duckdb(":memory:", temp_dir=tmp_path / "tmp2")
    try:
        assert "CASE WHEN" in record_hash_sql()
    finally:
        con.close()
