from __future__ import annotations

import json
import zipfile
from datetime import datetime
from pathlib import Path

import geopandas as gpd
import pyarrow as pa
import pyarrow.parquet as pq
from shapely.geometry import Polygon

from script.profile_raw_data import parse_args, run_profiling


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
    # Exact == 1 proves lowercase airport_fee in 2025 was coalesced, NOT dropped to NULL!
    d9 = summary["dq_and_coverage"]["dq09_residual"]
    assert d9["flex_known_inconsistent_rows"] == 1
    assert d9["flex_diff_2_50_rows"] == 1
    assert d9["strict_null_rows"] == 1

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

    # Markdown report checks: no #anchor links, mentions approximate quantiles & Threshold Note
    md = (output / "profiling_report.md").read_text(encoding="utf-8")
    assert "approx_quantile" in md
    assert "](#" not in md
    assert "Threshold Confirmation Note" in md
    assert b"\r\n" not in (output / "profiling_report.md").read_bytes()


def _write_custom_lookup_and_zip(
    landing: Path,
    csv_lines: list[str],
    gdf: gpd.GeoDataFrame,
) -> None:
    (landing / "taxi_zone_lookup.csv").write_text("\n".join(csv_lines) + "\n", encoding="utf-8")
    shp_dir = landing / "_shp_tmp"
    shp_dir.mkdir(exist_ok=True)
    gdf.to_file(shp_dir / "taxi_zones.shp")
    with zipfile.ZipFile(landing / "taxi_zones.zip", "w") as zf:
        for f in shp_dir.iterdir():
            zf.write(f, arcname=f"taxi_zones/{f.name}")
    for f in shp_dir.iterdir():
        f.unlink()
    shp_dir.rmdir()


def test_profile_case_variant_coalesce_preserves_values(tmp_path: Path) -> None:
    landing = tmp_path / "landing"
    output = tmp_path / "out"
    landing.mkdir()
    _write_lookup_and_zip(landing)

    r24 = [_trip_row(airport_fee=1.75, total_amount=23.75, include_cbd=False)]
    _write_parquet(r24, landing / "yellow_tripdata_2024-01.parquet")

    # 2025 file uses lowercase airport_fee with float32 dtype drift
    r25 = [
        _trip_row(
            pickup=datetime(2025, 1, 6, 10, 0, 0),
            dropoff=datetime(2025, 1, 6, 10, 15, 0),
            airport_fee=1.75,
            cbd_congestion_fee=0.75,
            total_amount=24.50,
        )
    ]
    cols = {k: [r[k] for r in r25] for k in r25[0]}
    cols["airport_fee"] = pa.array(cols.pop("Airport_fee"), type=pa.float32())
    pq.write_table(pa.table(cols), landing / "yellow_tripdata_2025-01.parquet")

    summary = run_profiling(landing_dir=landing, output_dir=output, temp_dir=tmp_path / "tmp")
    d9 = summary["dq_and_coverage"]["dq09_residual"]
    assert "airport_fee" in summary["schema_drift"]["case_variant_collisions"]
    assert d9["strict_null_rows"] == 0
    assert d9["known_inconsistent_rows"] == 0
    assert d9["strict_inconsistent_rows"] == 0


def test_profile_dq02_near_duplicates_and_dq13_codes(tmp_path: Path) -> None:
    landing = tmp_path / "landing"
    output = tmp_path / "out"
    landing.mkdir()
    _write_lookup_and_zip(landing)

    rows = [
        # Pair of 7-col near-duplicates (differ only in tip_amount / passenger_count)
        _trip_row(
            pickup=datetime(2024, 6, 1, 12, 0),
            dropoff=datetime(2024, 6, 1, 12, 10),
            tip_amount=2.0,
            passenger_count=1.0,
            total_amount=21.0,
            include_cbd=False,
        ),
        _trip_row(
            pickup=datetime(2024, 6, 1, 12, 0),
            dropoff=datetime(2024, 6, 1, 12, 10),
            tip_amount=3.0,
            passenger_count=2.0,
            total_amount=21.0,
            include_cbd=False,
        ),
        # DQ13 source Unknown codes (99, 5, 264) + NULL payment_type
        _trip_row(
            pickup=datetime(2024, 6, 2, 12, 0),
            dropoff=datetime(2024, 6, 2, 12, 10),
            ratecode_id=99.0,
            payment_type=5,
            pu=264,
            do=264,
            include_cbd=False,
        ),
        _trip_row(
            pickup=datetime(2024, 6, 3, 12, 0),
            dropoff=datetime(2024, 6, 3, 12, 10),
            payment_type=None,  # type: ignore[arg-type]
            include_cbd=False,
        ),
    ]
    _write_parquet(rows, landing / "yellow_tripdata_2024-06.parquet")

    summary = run_profiling(landing_dir=landing, output_dir=output, temp_dir=tmp_path / "tmp")
    d2 = summary["dq_and_coverage"]["dq02_near_7col_duplicates"]
    cc = summary["dq_and_coverage"]["core_counts"]
    assert d2 == {"within_file_groups": 1, "within_file_total_rows": 2}
    assert cc["ratecode_99_rows"] == 1
    assert cc["payment_5_rows"] == 1
    assert cc["payment_null_rows"] == 1
    assert cc["pu_264_rows"] == 1
    assert cc["do_264_rows"] == 1


def test_profile_dq15_separates_2024_and_pre_2024_rows_in_2025_files(tmp_path: Path) -> None:
    landing = tmp_path / "landing"
    output = tmp_path / "out"
    landing.mkdir()
    _write_lookup_and_zip(landing)

    rows_2025 = [
        _trip_row(
            pickup=datetime(2007, 12, 5, 18, 45),
            dropoff=datetime(2007, 12, 5, 19, 0),
            cbd_congestion_fee=0.75,
        ),
        _trip_row(
            pickup=datetime(2024, 12, 31, 23, 55),
            dropoff=datetime(2025, 1, 1, 0, 5),
            cbd_congestion_fee=0.0,
        ),
        _trip_row(
            pickup=datetime(2025, 1, 3, 9, 0),
            dropoff=datetime(2025, 1, 3, 9, 10),
            cbd_congestion_fee=0.75,
        ),
        _trip_row(
            pickup=datetime(2025, 1, 5, 9, 0),
            dropoff=datetime(2025, 1, 5, 9, 10),
            cbd_congestion_fee=0.75,
        ),
    ]
    _write_parquet(rows_2025, landing / "yellow_tripdata_2025-01.parquet")

    summary = run_profiling(landing_dir=landing, output_dir=output, temp_dir=tmp_path / "tmp")
    d15 = summary["dq_and_coverage"]["dq15_cbd_congestion_fee"]
    assert d15["non_null_2024_rows"] == 1
    assert d15["non_null_2024_positive_rows"] == 0
    assert d15["non_null_other_years_rows"] == 1
    assert d15["non_null_other_years_positive_rows"] == 1
    assert d15["non_null_2025_rows"] == 2
    assert d15["pre_cbd_2025_01_01_to_04_rows"] == 1
    assert d15["pre_cbd_2025_01_01_to_04_positive_rows"] == 1


def test_profile_dq16_all_five_boroughs_and_threshold_denominators(tmp_path: Path) -> None:
    landing = tmp_path / "landing"
    output = tmp_path / "out"
    landing.mkdir()
    csv_lines = [
        "LocationID,Borough,Zone,service_zone",
        "1,Manhattan,Midtown,Yellow Zone",
        "2,Queens,Astoria,Boro Zone",
        "3,Brooklyn,DUMBO,Boro Zone",
        "4,Bronx,Fordham,Boro Zone",
        "5,Staten Island,St. George,Boro Zone",
        "264,Unknown,NV,N/A",
        "265,N/A,Outside of NYC,N/A",
    ]
    gdf = gpd.GeoDataFrame(
        {"LocationID": [1, 2, 3, 4, 5], "zone": ["M", "Q", "Bk", "Bx", "SI"]},
        geometry=[Polygon([(i, 0), (i + 1, 0), (i + 1, 1), (i, 1)]) for i in range(5)],
        crs="EPSG:2263",
    )
    _write_custom_lookup_and_zip(landing, csv_lines, gdf)

    rows = [
        # Manhattan: clean CC tip=3/15=20%
        _trip_row(pu=1, do=2, include_cbd=False),
        # Queens: clean CC tip=30/10=300% (>2.0x)
        _trip_row(
            pickup=datetime(2024, 5, 11, 10, 0),
            dropoff=datetime(2024, 5, 11, 10, 10),
            pu=2,
            fare_amount=10.0,
            tip_amount=30.0,
            total_amount=44.0,
            include_cbd=False,
        ),
        # Brooklyn: Flex Fare (NULL passenger_count)
        _trip_row(
            pickup=datetime(2024, 5, 12, 10, 0),
            dropoff=datetime(2024, 5, 12, 10, 10),
            pu=3,
            payment_type=0,
            passenger_count=None,
            ratecode_id=None,
            store_and_fwd_flag=None,
            congestion_surcharge=None,
            airport_fee=None,
            include_cbd=False,
        ),
        # Bronx: Dispute (excluded from revenue_eligible)
        _trip_row(
            pickup=datetime(2024, 5, 13, 10, 0),
            dropoff=datetime(2024, 5, 13, 10, 10),
            pu=4,
            payment_type=4,
            include_cbd=False,
        ),
        # Staten Island: clean CC tip=2/10=20%
        _trip_row(
            pickup=datetime(2024, 5, 14, 10, 0),
            dropoff=datetime(2024, 5, 14, 10, 10),
            pu=5,
            fare_amount=10.0,
            tip_amount=2.0,
            total_amount=16.0,
            include_cbd=False,
        ),
        # Manhattan extra row to verify top_3_values ordering (Manhattan=2 first)
        _trip_row(
            pickup=datetime(2024, 5, 15, 10, 0),
            dropoff=datetime(2024, 5, 15, 10, 10),
            pu=1,
            payment_type=2,
            include_cbd=False,
        ),
    ]
    _write_parquet(rows, landing / "yellow_tripdata_2024-05.parquet")

    summary = run_profiling(landing_dir=landing, output_dir=output, temp_dir=tmp_path / "tmp")
    boroughs = {
        r["borough"]: r for r in summary["dq_and_coverage"]["dq16_coverage_by_year_borough"]
    }
    assert {"Manhattan", "Queens", "Brooklyn", "Bronx", "Staten Island"} <= set(boroughs)
    assert boroughs["Brooklyn"]["flex_fare_share_pct"] == 100.0
    assert boroughs["Brooklyn"]["passenger_coverage_pct"] == 0.0
    assert boroughs["Bronx"]["revenue_coverage_pct"] == 0.0
    assert boroughs["Staten Island"]["revenue_coverage_pct"] == 100.0

    # top_3_values ordering check on PULocationID (pu=1 appears twice -> ranked #1)
    pu_prof = next(
        p for p in summary["column_profiles"]["yellow_trip_2024"] if p["column"] == "PULocationID"
    )
    assert pu_prof["top_3_values"][0]["value"] == "1"
    assert pu_prof["top_3_values"][0]["count"] == 2

    # Threshold validation uses scoped denominator for tip_fare_ratio_cc
    tv = {r["metric"]: r for r in summary["dq_and_coverage"]["threshold_validation"]}
    tip_tv = tv["tip_fare_ratio_cc"]
    assert tip_tv["denominator_count"] == 3  # Manhattan #1, Queens, Staten Island
    assert tip_tv["outside_row_count"] == 1
    assert tip_tv["outside_pct_of_eligible"] == 33.3333
    assert tip_tv["outside_pct_of_all"] == 16.6667
    assert tip_tv["includes_nulls"] is False
    assert tv["passenger_count"]["includes_nulls"] is True
    assert tv["passenger_count"]["denominator_count"] == 6


def test_profile_invalid_epsg2263_geometry_detected(tmp_path: Path) -> None:
    landing = tmp_path / "landing"
    output = tmp_path / "out"
    landing.mkdir()
    bowtie = Polygon([(0, 0), (10, 10), (10, 0), (0, 10), (0, 0)])
    gdf = gpd.GeoDataFrame(
        {"LocationID": [1], "zone": ["Bowtie"]},
        geometry=[bowtie],
        crs="EPSG:2263",
    )
    _write_custom_lookup_and_zip(
        landing,
        ["LocationID,Borough,Zone,service_zone", "1,Manhattan,Bowtie,Yellow Zone"],
        gdf,
    )
    _write_parquet(
        [_trip_row(pu=1, do=1, include_cbd=False)],
        landing / "yellow_tripdata_2024-01.parquet",
    )

    summary = run_profiling(landing_dir=landing, output_dir=output, temp_dir=tmp_path / "tmp")
    assert summary["spatial_and_lookup"]["invalid_geometry_count_source_crs"] == 1


def test_parse_args_defaults_and_overrides(tmp_path: Path) -> None:
    defaults = parse_args([])
    assert defaults.landing_dir.name == "landing"
    assert defaults.output_dir.name == "profiling"
    assert defaults.temp_dir.name == "tmp"

    custom = parse_args(
        [
            "--landing-dir",
            str(tmp_path / "in"),
            "--output-dir",
            str(tmp_path / "out"),
            "--memory-limit",
            "4GB",
            "--temp-dir",
            str(tmp_path / "spill"),
        ]
    )
    assert custom.landing_dir == tmp_path / "in"
    assert custom.output_dir == tmp_path / "out"
    assert custom.memory_limit == "4GB"
    assert custom.temp_dir == tmp_path / "spill"
