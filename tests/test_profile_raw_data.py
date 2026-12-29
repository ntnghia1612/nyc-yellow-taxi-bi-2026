from __future__ import annotations

import json
import zipfile
from datetime import datetime
from pathlib import Path

import geopandas as gpd
import pyarrow as pa
import pyarrow.parquet as pq
from shapely.geometry import Polygon

from script.profile_raw_data import run_profiling


def _trip_row(
    *,
    vendor_id: int = 2,
    pickup: datetime = datetime(2024, 5, 10, 10, 0, 0),
    dropoff: datetime = datetime(2024, 5, 10, 10, 15, 0),
    passenger_count: float | None = 1.0,
    trip_distance: float | None = 2.5,
    ratecode_id: float | None = 1.0,
    store_and_fwd_flag: str | None = "N",
    pu: int = 1,
    do: int = 2,
    payment_type: int = 1,
    fare_amount: float | None = 15.0,
    extra: float | None = 0.0,
    mta_tax: float | None = 0.5,
    tip_amount: float | None = 3.0,
    tolls_amount: float | None = 0.0,
    improvement_surcharge: float | None = 1.0,
    total_amount: float | None = 22.0,
    congestion_surcharge: float | None = 2.5,
    airport_fee: float | None = 0.0,
    cbd_congestion_fee: float | None = None,
    include_cbd: bool = True,
) -> dict[str, object]:
    row: dict[str, object] = {
        "VendorID": vendor_id,
        "tpep_pickup_datetime": pickup,
        "tpep_dropoff_datetime": dropoff,
        "passenger_count": passenger_count,
        "trip_distance": trip_distance,
        "RatecodeID": ratecode_id,
        "store_and_fwd_flag": store_and_fwd_flag,
        "PULocationID": pu,
        "DOLocationID": do,
        "payment_type": payment_type,
        "fare_amount": fare_amount,
        "extra": extra,
        "mta_tax": mta_tax,
        "tip_amount": tip_amount,
        "tolls_amount": tolls_amount,
        "improvement_surcharge": improvement_surcharge,
        "total_amount": total_amount,
        "congestion_surcharge": congestion_surcharge,
        "Airport_fee": airport_fee,
    }
    if include_cbd:
        row["cbd_congestion_fee"] = cbd_congestion_fee
    return row


def _write_parquet(
    rows: list[dict[str, object]],
    path: Path,
    *,
    airport_col_lower: bool = False,
    vendor_i32: bool = False,
) -> None:
    cols = {k: [r[k] for r in rows] for k in rows[0]}
    if airport_col_lower:
        cols["airport_fee"] = cols.pop("Airport_fee")
    table = pa.table(cols)
    if vendor_i32:
        idx = table.schema.get_field_index("VendorID")
        table = table.set_column(idx, "VendorID", table["VendorID"].cast(pa.int32()))
    pq.write_table(table, path)


def _write_lookup_and_zip(landing: Path) -> None:
    (landing / "taxi_zone_lookup.csv").write_text(
        "\n".join(
            [
                "LocationID,Borough,Zone,service_zone",
                "1,Manhattan,Midtown,Yellow Zone",
                "2,Queens,Corona,Boro Zone",
                "3,Queens,Corona,Boro Zone",  # duplicate Zone name
                "264,Unknown,NV,N/A",
                "265,N/A,Outside of NYC,N/A",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    # Build shapefile for IDs 1, 2, 3 (missing 264, 265) in EPSG:2263
    gdf = gpd.GeoDataFrame(
        {"LocationID": [1, 2, 3], "zone": ["Midtown", "Corona", "Corona"]},
        geometry=[
            Polygon([(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)]),
            Polygon([(10, 0), (20, 0), (20, 10), (10, 10), (10, 0)]),
            Polygon([(20, 0), (30, 0), (30, 10), (20, 10), (20, 0)]),
        ],
        crs="EPSG:2263",
    )
    shp_dir = landing / "_shp_tmp"
    shp_dir.mkdir(exist_ok=True)
    shp_path = shp_dir / "taxi_zones.shp"
    gdf.to_file(shp_path)
    with zipfile.ZipFile(landing / "taxi_zones.zip", "w") as zf:
        for f in shp_dir.iterdir():
            # Nest under taxi_zones/ to match official TLC archive layout
            zf.write(f, arcname=f"taxi_zones/{f.name}")
    for f in shp_dir.iterdir():
        f.unlink()
    shp_dir.rmdir()


def test_profile_raw_data_covers_schema_drift_and_dq_rules(tmp_path: Path) -> None:
    landing = tmp_path / "landing"
    output = tmp_path / "out"
    duck_tmp = tmp_path / "tmp"
    landing.mkdir()
    _write_lookup_and_zip(landing)

    # 2024 synthetic file (19 cols, no cbd_congestion_fee, VendorID int32)
    rows_2024 = [
        # 1. Clean trip (valid, tip 3/15 = 20%)
        _trip_row(include_cbd=False),
        # 2. Exact within-file dup of #1 (DQ01)
        _trip_row(include_cbd=False),
        # 3. Out-of-window trip duplicated twice (tests DQ01∩DQ03 overlap!)
        _trip_row(
            pickup=datetime(2023, 12, 31, 23, 50),
            dropoff=datetime(2024, 1, 1, 0, 5),
            include_cbd=False,
        ),
        _trip_row(
            pickup=datetime(2023, 12, 31, 23, 50),
            dropoff=datetime(2024, 1, 1, 0, 5),
            include_cbd=False,
        ),
        # 4. High speed (>80 mph) but valid dropoff > pickup and valid DO (DQ10 separation)
        _trip_row(
            pickup=datetime(2024, 5, 11, 10, 0, 0),
            dropoff=datetime(2024, 5, 11, 10, 10, 0),
            trip_distance=20.0,  # 120 mph
            pu=2,
            do=3,
            include_cbd=False,
        ),
        # 5. Flex Fare co-missing 5 cols with residual = 2.50 (DQ09, DQ13)
        _trip_row(
            pickup=datetime(2024, 5, 12, 10, 0, 0),
            dropoff=datetime(2024, 5, 12, 10, 10, 0),
            payment_type=0,
            passenger_count=None,
            ratecode_id=None,
            store_and_fwd_flag=None,
            congestion_surcharge=None,
            airport_fee=None,
            fare_amount=15.0,
            tip_amount=0.0,
            extra=0.0,
            mta_tax=0.5,
            improvement_surcharge=1.0,
            total_amount=19.0,  # known=16.5 -> residual=2.50
            include_cbd=False,
        ),
        # 6. Credit card tip ratio > 2.0x (DQ11)
        _trip_row(
            pickup=datetime(2024, 5, 13, 10, 0, 0),
            dropoff=datetime(2024, 5, 13, 10, 10, 0),
            fare_amount=10.0,
            tip_amount=30.0,  # 3.0x
            total_amount=44.0,
            include_cbd=False,
        ),
        # 7. Passenger count valid (2) but trip_distance=0 -> NOT passenger eligible (DQ12)
        #    while still revenue_eligible (DQ07)
        _trip_row(
            pickup=datetime(2024, 5, 14, 10, 0, 0),
            dropoff=datetime(2024, 5, 14, 10, 5, 0),
            passenger_count=2.0,
            trip_distance=0.0,
            include_cbd=False,
        ),
        # 8. Orphan location ID + passenger_count = 8 (DQ12, DQ14)
        _trip_row(
            pickup=datetime(2024, 5, 15, 10, 0, 0),
            dropoff=datetime(2024, 5, 15, 10, 10, 0),
            passenger_count=8.0,
            pu=999,
            do=265,
            include_cbd=False,
        ),
    ]
    _write_parquet(rows_2024, landing / "yellow_tripdata_2024-05.parquet", vendor_i32=True)

    # 2025 synthetic file (20 cols, lowercase airport_fee casing drift + Helix dur=0 + CBD)
    rows_2025 = [
        # Cross-file exact dup of 2024 #1 (cbd=None matches missing cbd in 2024)
        _trip_row(cbd_congestion_fee=None),
        # Pre-CBD 2025-01-03 row
        _trip_row(
            pickup=datetime(2025, 1, 3, 9, 0, 0),
            dropoff=datetime(2025, 1, 3, 9, 10, 0),
            cbd_congestion_fee=0.0,
        ),
        # Post-CBD 2025-01-05 row
        _trip_row(
            pickup=datetime(2025, 1, 5, 9, 0, 0),
            dropoff=datetime(2025, 1, 5, 9, 10, 0),
            cbd_congestion_fee=0.75,
            total_amount=22.75,
        ),
        # Helix (VendorID=7) duration == 0
        _trip_row(
            vendor_id=7,
            pickup=datetime(2025, 1, 6, 9, 0, 0),
            dropoff=datetime(2025, 1, 6, 9, 0, 0),
            cbd_congestion_fee=0.75,
            total_amount=22.75,
            ratecode_id=99.0,
            payment_type=5,
            pu=264,
            do=264,
        ),
    ]
    _write_parquet(rows_2025, landing / "yellow_tripdata_2025-01.parquet", airport_col_lower=True)

    summary = run_profiling(
        landing_dir=landing,
        output_dir=output,
        memory_limit="2GB",
        temp_dir=duck_tmp,
    )

    assert (output / "profiling_summary.json").exists()
    assert (output / "profiling_report.md").exists()
    loaded = json.loads((output / "profiling_summary.json").read_text(encoding="utf-8"))
    assert loaded["schema_drift"]["per_file_sum_rows"] == 13
    assert loaded["dq_and_coverage"]["core_counts"]["total_rows"] == 13
    assert "cbd_congestion_fee" in loaded["schema_drift"]["missing_columns_across_files"]
    assert "airport_fee" in loaded["schema_drift"]["case_variant_collisions"]
    assert "VendorID" in loaded["schema_drift"]["type_drift_columns"]

    # DQ14 lookup/spatial checks
    sp = summary["spatial_and_lookup"]
    assert sp["literal_na_count"] == 2  # keep_default_na=False preserved N/A
    assert sp["duplicate_zone_names"] == [
        {"zone_name": "Corona", "count": 2, "location_ids": [2, 3]}
    ]
    assert sp["orphan_pu_rows"] == 1
    assert sp["missing_geometry_location_ids"] == [264, 265]

    # DQ01 within-file, cross-file & DQ01∩DQ03 overlap
    d1 = summary["dq_and_coverage"]["dq01_exact_20col_duplicates"]
    assert d1["within_file_excess_rows"] == 2  # clean dup + out-of-window dup
    assert d1["within_file_excess_out_of_window_overlap_dq03"] == 1
    assert d1["cross_file_only_excess_rows"] == 1  # 2025 row matching 2024 row #1
    assert d1["out_of_window_after_within_file_dq01"] == 1  # 2 raw - 1 overlap
    assert d1["expected_fact_rows_after_dq01_then_dq03"] == 10  # 13 - 2 - 1

    # DQ09 strict NULL vs known residual=2.50 on Flex Fare
    d9 = summary["dq_and_coverage"]["dq09_residual"]
    assert d9["flex_known_inconsistent_rows"] == 1
    assert d9["flex_diff_2_50_rows"] == 1
    assert d9["strict_null_rows"] >= 1

    # DQ10 speed > 80 mph does NOT drop from dropoff_eligible_count
    cc = summary["dq_and_coverage"]["core_counts"]
    assert cc["speed_over_80"] == 1
    assert cc["speed_over_80_still_dropoff_eligible"] == 1
    helix = next(
        r
        for r in summary["dq_and_coverage"]["dq10_vendor_duration_breakdown"]
        if r["vendor_id"] == 7
    )
    assert helix["duration_zero_rows"] == 1

    # DQ11 > 2.0x tip ratio caught
    assert cc["tip_ratio_over_2"] == 1

    # DQ12 passenger_eligible requires valid_trip_count = 1 (distance=0 row excluded)
    assert cc["pax_1_to_6_in_window"] > cc["pax_eligible_valid"]
    assert cc["dist_nonpos_rev_eligible"] == 1

    # DQ15 CBD fee earliest positive date
    d15 = summary["dq_and_coverage"]["dq15_cbd_congestion_fee"]
    assert d15["non_null_2024_rows"] == 0
    assert d15["first_positive_pickup_ts"] == "2025-01-05T09:00:00"
    assert d15["pre_cbd_2025_01_01_to_04_rows"] == 1

    # Markdown report checks: no #anchor links, mentions approximate quantiles
    md = (output / "profiling_report.md").read_text(encoding="utf-8")
    assert "approx_quantile" in md
    assert "](#" not in md
