"""Integration tests for Phase 2 staging pipeline, rollback, checkpoints, and re-publish reload."""

from __future__ import annotations

import hashlib
import json
import zipfile
from datetime import datetime
from pathlib import Path

import geopandas as gpd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from shapely.geometry import GeometryCollection, LineString, Polygon

from custom.dw_config import INITIAL_WATERMARK, connect_duckdb, generate_batch_id
from custom.init_duckdb import init_duckdb
from data_exporters.duckdbloader import export_to_duckdb, stage_batch_to_duckdb
from data_loaders.get_lset_cet import select_batch
from data_loaders.load_manifest import sync_manifest
from data_loaders.load_reference_data import (
    _extract_polygonal,
    load_reference_data,
    load_reference_tables,
)
from data_loaders.load_yellow_trips import build_staging_plan, load_yellow_trips
from transformers.clean_stage import clean_stage


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _write_trip_parquet(
    path: Path,
    rows: list[dict[str, object]],
    *,
    include_cbd: bool = False,
) -> tuple[str, int, list[str]]:
    fields = [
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
        ("Airport_fee", pa.float64()),
    ]
    if include_cbd:
        fields.append(("cbd_congestion_fee", pa.float64()))
    table = pa.table(
        {name: [r.get(name) for r in rows] for name, _ in fields},
        schema=pa.schema(fields),
    )
    pq.write_table(table, path)
    return _sha256(path), len(rows), [name for name, _ in fields]


def _trip(pickup: datetime, dropoff: datetime, **overrides: object) -> dict[str, object]:
    row: dict[str, object] = {
        "VendorID": 2,
        "tpep_pickup_datetime": pickup,
        "tpep_dropoff_datetime": dropoff,
        "passenger_count": 1,
        "trip_distance": 2.5,
        "RatecodeID": 1,
        "store_and_fwd_flag": "N",
        "PULocationID": 132,
        "DOLocationID": 161,
        "payment_type": 1,
        "fare_amount": 12.0,
        "extra": 1.0,
        "mta_tax": 0.5,
        "tip_amount": 2.0,
        "tolls_amount": 0.0,
        "improvement_surcharge": 1.0,
        "total_amount": 19.0,
        "congestion_surcharge": 2.5,
        "Airport_fee": 0.0,
    }
    row.update(overrides)
    return row


def _write_reference_files(landing_dir: Path) -> tuple[dict[str, object], dict[str, object]]:
    lookup_csv = landing_dir / "taxi_zone_lookup.csv"
    lookup_csv.write_text(
        "\n".join(
            [
                '"LocationID","Borough","Zone","service_zone"',
                '56,"Queens","Corona","Boro Zone"',
                '57,"Queens","Corona","Boro Zone"',
                '132,"Queens","JFK Airport","Airports"',
                '264,"Unknown","N/A","N/A"',
                '265,"N/A","Outside of NYC","N/A"',
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    # Create valid polygon + self-intersecting bowtie polygon in EPSG:2263 inside nested zip dir.
    valid_poly = Polygon([(980000, 190000), (981000, 190000), (981000, 191000), (980000, 191000)])
    bowtie_poly = Polygon([(982000, 190000), (983000, 191000), (982000, 191000), (983000, 190000)])
    gdf = gpd.GeoDataFrame(
        {"LocationID": [56, 132]},
        geometry=[valid_poly, bowtie_poly],
        crs="EPSG:2263",
    )
    shp_dir = landing_dir / "_shp_src"
    shp_dir.mkdir()
    shp_path = shp_dir / "taxi_zones.shp"
    gdf.to_file(shp_path)

    zones_zip = landing_dir / "taxi_zones.zip"
    with zipfile.ZipFile(zones_zip, "w") as zf:
        for part in shp_dir.iterdir():
            zf.write(part, arcname=f"taxi_zones/{part.name}")

    lookup_entry = {
        "file_name": lookup_csv.name,
        "file_type": "taxi_zone_lookup",
        "year_month": None,
        "source_url": "https://example.com/taxi_zone_lookup.csv",
        "etag": None,
        "byte_size": lookup_csv.stat().st_size,
        "row_count": 5,
        "column_names": ["LocationID", "Borough", "Zone", "service_zone"],
        "sha256": _sha256(lookup_csv),
        "downloaded_at": "2026-01-01T00:00:00Z",
    }
    zip_entry = {
        "file_name": zones_zip.name,
        "file_type": "taxi_zones_boundary",
        "year_month": None,
        "source_url": "https://example.com/taxi_zones.zip",
        "etag": "etag123",
        "byte_size": zones_zip.stat().st_size,
        "row_count": None,
        "column_names": None,
        "sha256": _sha256(zones_zip),
        "downloaded_at": "2026-01-01T00:00:00Z",
    }
    return lookup_entry, zip_entry


def _build_fixture(tmp_path: Path) -> tuple[Path, Path, Path, Path]:
    landing = tmp_path / "landing"
    landing.mkdir()
    db_path = tmp_path / "duckdb" / "warehouse.duckdb"
    temp_dir = tmp_path / "duckdb" / "tmp"
    manifest_path = landing / "source_manifest.json"

    lookup_entry, zip_entry = _write_reference_files(landing)

    jan_rows = [
        _trip(datetime(2024, 1, 5, 8, 0, 0), datetime(2024, 1, 5, 8, 12, 0)),
        # Exact DQ01 duplicate of row 1
        _trip(datetime(2024, 1, 5, 8, 0, 0), datetime(2024, 1, 5, 8, 12, 0)),
        # Out-of-window DQ03 row
        _trip(datetime(2023, 12, 31, 23, 55, 0), datetime(2024, 1, 1, 0, 5, 0)),
    ]
    feb_rows = [
        _trip(datetime(2024, 2, 10, 9, 0, 0), datetime(2024, 2, 10, 9, 15, 0)),
        _trip(datetime(2024, 2, 29, 23, 30, 0), datetime(2024, 2, 29, 23, 45, 0)),
    ]
    jan25_rows = [
        _trip(
            datetime(2025, 1, 6, 9, 0, 0),
            datetime(2025, 1, 6, 9, 15, 0),
            cbd_congestion_fee=0.75,
            total_amount=19.75,
        ),
    ]

    entries = [lookup_entry, zip_entry]
    for fname, ym, rows, cbd in [
        ("yellow_tripdata_2024-01.parquet", "2024-01", jan_rows, False),
        ("yellow_tripdata_2024-02.parquet", "2024-02", feb_rows, False),
        ("yellow_tripdata_2025-01.parquet", "2025-01", jan25_rows, True),
    ]:
        fpath = landing / fname
        sha, rcount, cols = _write_trip_parquet(fpath, rows, include_cbd=cbd)
        entries.append(
            {
                "file_name": fname,
                "file_type": "yellow_trip",
                "year_month": ym,
                "source_url": f"https://example.com/{fname}",
                "etag": None,
                "byte_size": fpath.stat().st_size,
                "row_count": rcount,
                "column_names": cols,
                "sha256": sha,
                "downloaded_at": "2026-01-01T00:00:00Z",
            }
        )

    manifest_path.write_text(json.dumps({"schema_version": 1, "files": entries}), encoding="utf-8")
    return landing, db_path, temp_dir, manifest_path


def test_end_to_end_staging_cap_reference_and_no_lset_commit(tmp_path: Path) -> None:
    landing, db_path, temp_dir, manifest_path = _build_fixture(tmp_path)

    init_res = init_duckdb(db_path=db_path, temp_dir=temp_dir)
    assert init_res["lset"] == INITIAL_WATERMARK

    man_res = sync_manifest(manifest_path, db_path=db_path, temp_dir=temp_dir)
    assert man_res["manifest_file_count"] == 5
    assert man_res["trip_file_count"] == 3

    ref_res = load_reference_tables(
        landing_dir=landing, db_path=db_path, temp_dir=temp_dir
    )
    assert ref_res["taxi_zone_rows"] == 5
    assert ref_res["taxi_zone_shape_rows"] == 2
    assert ref_res["repaired_geometry_count"] == 1
    assert ref_res["missing_geometry_ids"] == [57, 264, 265]

    batch = select_batch(db_path=db_path, temp_dir=temp_dir)
    assert len(batch["selected_files"]) == 2  # <= 2 files cap
    assert [f["year_month"] for f in batch["selected_files"]] == ["2024-01", "2024-02"]
    assert batch["cet"] == "2024-02-29 23:59:59"  # leap year

    plan = build_staging_plan(batch, landing_dir=landing, db_path=db_path, temp_dir=temp_dir)
    plan = clean_stage(plan)
    stage_res = stage_batch_to_duckdb(plan, db_path=db_path, temp_dir=temp_dir)

    assert stage_res["status"] == "STAGED"
    assert stage_res["raw_rows_loaded"] == 5
    assert stage_res["dq01_duplicates_logged"] == 1
    assert stage_res["clean_trip_rows"] == 3  # 5 raw - 1 DQ01 - 1 DQ03

    con = connect_duckdb(db_path, temp_dir=temp_dir)
    try:
        # Watermark MUST stay unchanged after duckdbloader.
        lset = con.execute(
            "SELECT lset FROM etl.metadata WHERE source_name = 'yellow_taxi'"
        ).fetchone()[0]
        assert lset.isoformat(sep=" ") == INITIAL_WATERMARK

        # Checkpoints for staged files MUST be 'STAGED', never 'COMPLETED'.
        cps = con.execute(
            "SELECT source_file_id, status FROM audit.file_checkpoint ORDER BY source_file_id"
        ).fetchall()
        assert cps == [(202401, "STAGED"), (202402, "STAGED"), (202501, "PENDING")]

        # Literal 'N/A' preserved in stage.taxi_zone.
        zone_264 = con.execute(
            "SELECT Borough, Zone, service_zone FROM stage.taxi_zone WHERE LocationID = 264"
        ).fetchone()
        assert zone_264 == ("Unknown", "N/A", "N/A")
        zone_265 = con.execute(
            "SELECT Borough, Zone, service_zone FROM stage.taxi_zone WHERE LocationID = 265"
        ).fetchone()
        assert zone_265 == ("N/A", "Outside of NYC", "N/A")

        # Centroid reprojected to EPSG:4326 NYC coordinates.
        lat, lon = con.execute(
            "SELECT centroid_lat, centroid_lon FROM stage.taxi_zone_shape WHERE LocationID = 132"
        ).fetchone()
        assert 40.0 < lat < 41.0
        assert -74.5 < lon < -73.5
    finally:
        con.close()


def test_mid_stage_failure_rolls_back_and_recovers_cleanly(tmp_path: Path) -> None:
    landing, db_path, temp_dir, manifest_path = _build_fixture(tmp_path)
    init_duckdb(db_path=db_path, temp_dir=temp_dir)
    sync_manifest(manifest_path, db_path=db_path, temp_dir=temp_dir)

    batch = select_batch(db_path=db_path, temp_dir=temp_dir)
    plan = build_staging_plan(batch, landing_dir=landing, db_path=db_path, temp_dir=temp_dir)

    def _boom(source_file_id: int, stage_point: str) -> None:
        if source_file_id == 202402 and stage_point == "after_raw_insert":
            raise RuntimeError("Simulated mid-stage crash")

    with pytest.raises(RuntimeError, match="Simulated mid-stage crash"):
        stage_batch_to_duckdb(plan, db_path=db_path, temp_dir=temp_dir, fault_hook=_boom)

    con = connect_duckdb(db_path, temp_dir=temp_dir)
    try:
        counts = con.execute(
            "SELECT source_file_id, COUNT(*) FROM stage.yellow_trip GROUP BY 1 ORDER BY 1"
        ).fetchall()
        assert counts == [(202401, 3)]  # 202402 rolled back completely
        cp_202402 = con.execute(
            "SELECT status FROM audit.file_checkpoint WHERE source_file_id = 202402"
        ).fetchone()[0]
        assert cp_202402 == "FAILED"
        batch_status = con.execute(
            "SELECT status FROM audit.etl_batch WHERE batch_id = ?",
            [batch["batch_id"]],
        ).fetchone()[0]
        assert batch_status == "FAILED"
        lset = con.execute(
            "SELECT lset FROM etl.metadata WHERE source_name = 'yellow_taxi'"
        ).fetchone()[0]
        assert lset.isoformat(sep=" ") == INITIAL_WATERMARK
    finally:
        con.close()

    # Re-run recovers both months with zero duplicates.
    batch2 = select_batch(db_path=db_path, temp_dir=temp_dir)
    assert [f["year_month"] for f in batch2["selected_files"]] == ["2024-01", "2024-02"]
    plan2 = build_staging_plan(batch2, landing_dir=landing, db_path=db_path, temp_dir=temp_dir)
    res2 = stage_batch_to_duckdb(plan2, db_path=db_path, temp_dir=temp_dir)
    assert res2["raw_rows_loaded"] == 5
    assert res2["dq01_duplicates_logged"] == 1
    assert res2["clean_trip_rows"] == 3


def test_republish_sha_change_deletes_old_raw_and_duplicate_log_and_skips_completed(
    tmp_path: Path,
) -> None:
    landing, db_path, temp_dir, manifest_path = _build_fixture(tmp_path)
    init_duckdb(db_path=db_path, temp_dir=temp_dir)
    sync_manifest(manifest_path, db_path=db_path, temp_dir=temp_dir)

    # First stage 2024-01 & 2024-02
    batch1 = select_batch(db_path=db_path, temp_dir=temp_dir)
    plan1 = build_staging_plan(batch1, landing_dir=landing, db_path=db_path, temp_dir=temp_dir)
    stage_batch_to_duckdb(plan1, db_path=db_path, temp_dir=temp_dir)

    # Simulate Phase 3 commit on all 3 months (mark COMPLETED & lset = 2025-01-31)
    con = connect_duckdb(db_path, temp_dir=temp_dir)
    try:
        con.execute("UPDATE audit.file_checkpoint SET status = 'COMPLETED'")
        con.execute(
            "UPDATE etl.metadata SET lset = TIMESTAMP '2025-01-31 23:59:59', "
            "cet = TIMESTAMP '2025-01-31 23:59:59' WHERE source_name = 'yellow_taxi'"
        )
    finally:
        con.close()

    # No-op check when nothing changed (no dangling RUNNING batch!)
    noop_batch = select_batch(db_path=db_path, temp_dir=temp_dir)
    assert noop_batch["no_op"] is True
    assert noop_batch["selected_files"] == []
    noop_res = stage_batch_to_duckdb(noop_batch, db_path=db_path, temp_dir=temp_dir)
    assert noop_res["status"] == "NO_OP"

    con = connect_duckdb(db_path, temp_dir=temp_dir)
    try:
        running = con.execute(
            "SELECT COUNT(*) FROM audit.etl_batch WHERE status = 'RUNNING'"
        ).fetchone()[0]
        assert running == 0
        noop_status = con.execute(
            "SELECT status, finished_at FROM audit.etl_batch WHERE batch_id = ?",
            [noop_batch["batch_id"]],
        ).fetchone()
        assert noop_status[0] == "NO_OP" and noop_status[1] is not None
    finally:
        con.close()

    # Re-publish 2024-01 with 1 clean row (drops previous duplicate row completely)
    jan_path = landing / "yellow_tripdata_2024-01.parquet"
    new_rows = [_trip(datetime(2024, 1, 15, 12, 0, 0), datetime(2024, 1, 15, 12, 10, 0))]
    new_sha, new_cnt, new_cols = _write_trip_parquet(jan_path, new_rows, include_cbd=False)
    payload = json.loads(manifest_path.read_text(encoding="utf-8"))
    for entry in payload["files"]:
        if entry["file_name"] == "yellow_tripdata_2024-01.parquet":
            entry["sha256"] = new_sha
            entry["row_count"] = new_cnt
            entry["column_names"] = new_cols
            entry["byte_size"] = jan_path.stat().st_size
    manifest_path.write_text(json.dumps(payload), encoding="utf-8")

    sync_res = sync_manifest(manifest_path, db_path=db_path, temp_dir=temp_dir)
    assert sync_res["unchanged_completed"] == 2
    assert sync_res["pending_or_changed"] == 1

    repub_batch = select_batch(db_path=db_path, temp_dir=temp_dir)
    assert [f["year_month"] for f in repub_batch["selected_files"]] == ["2024-01"]
    assert repub_batch["cet"] == "2025-01-31 23:59:59"  # never moves watermark backwards

    repub_plan = build_staging_plan(
        repub_batch, landing_dir=landing, db_path=db_path, temp_dir=temp_dir
    )
    stage_batch_to_duckdb(repub_plan, db_path=db_path, temp_dir=temp_dir)

    con = connect_duckdb(db_path, temp_dir=temp_dir)
    try:
        assert con.execute(
            "SELECT COUNT(*) FROM stage.yellow_trip WHERE source_file_id = 202401"
        ).fetchone()[0] == 1
        assert con.execute(
            "SELECT COUNT(*) FROM audit.duplicate_log WHERE source_file_id = 202401"
        ).fetchone()[0] == 0
        assert con.execute("SELECT COUNT(*) FROM stage.clean_trip").fetchone()[0] == 1
    finally:
        con.close()


def test_sha256_mismatch_raises(tmp_path: Path) -> None:
    landing, db_path, temp_dir, manifest_path = _build_fixture(tmp_path)
    init_duckdb(db_path=db_path, temp_dir=temp_dir)
    sync_manifest(manifest_path, db_path=db_path, temp_dir=temp_dir)

    batch = select_batch(db_path=db_path, temp_dir=temp_dir, only_year_months=["2024-01"])
    # Tamper file on disk without updating manifest.
    (landing / "yellow_tripdata_2024-01.parquet").write_bytes(b"corrupted")

    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        build_staging_plan(batch, landing_dir=landing, db_path=db_path, temp_dir=temp_dir)

    con = connect_duckdb(db_path, temp_dir=temp_dir)
    try:
        status, finished_at = con.execute(
            "SELECT status, finished_at FROM audit.etl_batch WHERE batch_id = ?",
            [batch["batch_id"]],
        ).fetchone()
        assert status == "FAILED" and finished_at is not None
    finally:
        con.close()


def test_republish_failure_rollback_and_contiguous_cet_and_batch_id_collision(
    tmp_path: Path,
) -> None:
    landing, db_path, temp_dir, manifest_path = _build_fixture(tmp_path)
    init_duckdb(db_path=db_path, temp_dir=temp_dir)
    sync_manifest(manifest_path, db_path=db_path, temp_dir=temp_dir)

    # Out-of-order load of 2025-01 while 2024-01 is still PENDING MUST NOT jump cet forward
    ooo_batch = select_batch(db_path=db_path, temp_dir=temp_dir, only_year_months=["2025-01"])
    assert ooo_batch["cet"] == INITIAL_WATERMARK

    # Stage 2024-01 & 2024-02 first
    b1 = select_batch(db_path=db_path, temp_dir=temp_dir)
    p1 = build_staging_plan(b1, landing_dir=landing, db_path=db_path, temp_dir=temp_dir)
    stage_batch_to_duckdb(p1, db_path=db_path, temp_dir=temp_dir)

    # Fail mid-republish of 2024-01 -> prior committed 3 rows & 1 dup row must remain intact
    def _boom(source_file_id: int, stage_point: str) -> None:
        if source_file_id == 202401 and stage_point == "after_raw_insert":
            raise RuntimeError("Mid-republish boom")

    jan_path = landing / "yellow_tripdata_2024-01.parquet"
    new_sha, new_cnt, new_cols = _write_trip_parquet(
        jan_path,
        [_trip(datetime(2024, 1, 20, 12, 0), datetime(2024, 1, 20, 12, 10))],
    )
    payload = json.loads(manifest_path.read_text(encoding="utf-8"))
    for entry in payload["files"]:
        if entry["file_name"] == "yellow_tripdata_2024-01.parquet":
            entry["sha256"] = new_sha
            entry["row_count"] = new_cnt
            entry["column_names"] = new_cols
            entry["byte_size"] = jan_path.stat().st_size
    manifest_path.write_text(json.dumps(payload), encoding="utf-8")
    sync_manifest(manifest_path, db_path=db_path, temp_dir=temp_dir)

    b2 = select_batch(db_path=db_path, temp_dir=temp_dir, only_year_months=["2024-01"])
    p2 = build_staging_plan(b2, landing_dir=landing, db_path=db_path, temp_dir=temp_dir)
    with pytest.raises(RuntimeError, match="Mid-republish boom"):
        stage_batch_to_duckdb(p2, db_path=db_path, temp_dir=temp_dir, fault_hook=_boom)

    con = connect_duckdb(db_path, temp_dir=temp_dir)
    try:
        assert con.execute(
            "SELECT COUNT(*) FROM stage.yellow_trip WHERE source_file_id = 202401"
        ).fetchone()[0] == 3
        assert con.execute(
            "SELECT COUNT(*) FROM audit.duplicate_log WHERE source_file_id = 202401"
        ).fetchone()[0] == 1
        assert con.execute(
            "SELECT status FROM audit.file_checkpoint WHERE source_file_id = 202401"
        ).fetchone()[0] == "FAILED"

        # Verify generate_batch_id same-second collision suffix
        fixed_ts = datetime(2026, 5, 1, 12, 0, 0)
        bid0 = generate_batch_id(con, fixed_ts)
        con.execute(
            "INSERT INTO audit.etl_batch VALUES (?, ?, NULL, 'NO_OP', ?, ?, 1)",
            [bid0, fixed_ts, fixed_ts, fixed_ts],
        )
        bid1 = generate_batch_id(con, fixed_ts)
        assert bid1 == f"{bid0}_01"
    finally:
        con.close()


def test_reference_edge_cases_manifest_errors_and_mage_parent_order(tmp_path: Path) -> None:
    # _extract_polygonal handles GeometryCollection & rejects empty geometry
    poly = Polygon([(0, 0), (1, 0), (1, 1), (0, 1)])
    gc = GeometryCollection([LineString([(0, 0), (2, 2)]), Polygon(), poly])
    assert _extract_polygonal(gc).equals(poly)
    with pytest.raises(ValueError, match="Empty polygonal"):
        _extract_polygonal(Polygon())

    # UTF-8 BOM CSV + __MACOSX stub + orphan shapefile ID + missing .shp + dup LocationID
    landing, db_path, temp_dir, manifest_path = _build_fixture(tmp_path)
    init_duckdb(db_path=db_path, temp_dir=temp_dir)
    bom_csv = landing / "taxi_zone_lookup.csv"
    bom_csv.write_bytes(b"\xef\xbb\xbf" + bom_csv.read_bytes())

    zones_zip = landing / "taxi_zones.zip"
    gdf = gpd.GeoDataFrame(
        {"LocationID": [56, 999]},
        geometry=[poly, Polygon([(2, 0), (3, 0), (3, 1), (2, 1)])],
        crs="EPSG:2263",
    )
    shp_dir = tmp_path / "shp2"
    shp_dir.mkdir()
    gdf.to_file(shp_dir / "taxi_zones.shp")
    with zipfile.ZipFile(zones_zip, "w") as zf:
        zf.writestr("__MACOSX/taxi_zones/._taxi_zones.shp", b"stub")
        for part in shp_dir.iterdir():
            zf.write(part, arcname=f"taxi_zones/{part.name}")

    ref_res = load_reference_tables(landing_dir=landing, db_path=db_path, temp_dir=temp_dir)
    assert ref_res["orphan_geometry_ids"] == [999]

    # Duplicate LocationID raises
    bom_csv.write_text(
        "LocationID,Borough,Zone,service_zone\n1,A,B,C\n1,A,B,C\n",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="Duplicate LocationID"):
        load_reference_tables(landing_dir=landing, db_path=db_path, temp_dir=temp_dir)

    # Missing .shp raises
    with zipfile.ZipFile(zones_zip, "w") as zf:
        zf.writestr("README.txt", "no shapefile here")
    bom_csv.write_text(
        "LocationID,Borough,Zone,service_zone\n56,Queens,Corona,Boro Zone\n",
        encoding="utf-8",
    )
    with pytest.raises(FileNotFoundError, match=r"No \.shp file"):
        load_reference_tables(landing_dir=landing, db_path=db_path, temp_dir=temp_dir)

    # Manifest validation: missing 'files' list + pre-encoded column_names + uppercase sha256
    bad_man = tmp_path / "bad_manifest.json"
    bad_man.write_text(json.dumps({"not_files": []}), encoding="utf-8")
    with pytest.raises(ValueError, match="'files' must be a list"):
        sync_manifest(bad_man, db_path=db_path, temp_dir=temp_dir)

    payload = json.loads(manifest_path.read_text(encoding="utf-8"))
    payload["files"][2]["column_names"] = json.dumps(["VendorID"])
    payload["files"][2]["sha256"] = payload["files"][2]["sha256"].upper()
    manifest_path.write_text(json.dumps(payload), encoding="utf-8")
    sync_manifest(manifest_path, db_path=db_path, temp_dir=temp_dir)

    con = connect_duckdb(db_path, temp_dir=temp_dir)
    try:
        stored_cols, stored_sha = con.execute(
            "SELECT column_names, sha256 FROM audit.source_manifest "
            "WHERE file_name = 'yellow_tripdata_2024-01.parquet'"
        ).fetchone()
        assert json.loads(stored_cols) == ["VendorID"]
        assert stored_sha == stored_sha.lower()
    finally:
        con.close()

    # Mage multi-parent resilience (decoy dict as args[0]) + COMPLETED skip + missing file FAILED
    decoy = {"taxi_zone_rows": 5}
    batch = select_batch(db_path=db_path, temp_dir=temp_dir, only_year_months=["2024-01"])
    plan = load_yellow_trips(decoy, batch, landing_dir=landing, db_path=db_path, temp_dir=temp_dir)
    transformed = clean_stage(decoy, plan)
    exported = export_to_duckdb(decoy, transformed, db_path=db_path, temp_dir=temp_dir)
    assert exported["status"] == "STAGED"

    # Reference entrypoint tolerates decoy arg[0] too
    with pytest.raises(FileNotFoundError):
        load_reference_data(decoy, batch, landing_dir=landing, db_path=db_path, temp_dir=temp_dir)
    con = connect_duckdb(db_path, temp_dir=temp_dir)
    try:
        assert con.execute(
            "SELECT status FROM audit.etl_batch WHERE batch_id = ?",
            [batch["batch_id"]],
        ).fetchone()[0] == "STAGED"
    finally:
        con.close()

    # Missing file on disk marks batch FAILED
    b_miss = select_batch(db_path=db_path, temp_dir=temp_dir, only_year_months=["2024-02"])
    (landing / "yellow_tripdata_2024-02.parquet").unlink()
    with pytest.raises(FileNotFoundError, match="Expected landing Parquet missing"):
        build_staging_plan(b_miss, landing_dir=landing, db_path=db_path, temp_dir=temp_dir)
    con = connect_duckdb(db_path, temp_dir=temp_dir)
    try:
        assert con.execute(
            "SELECT status FROM audit.etl_batch WHERE batch_id = ?",
            [b_miss["batch_id"]],
        ).fetchone()[0] == "FAILED"
    finally:
        con.close()

    # COMPLETED+SHA match is skipped inside build_staging_plan
    con = connect_duckdb(db_path, temp_dir=temp_dir)
    try:
        con.execute(
            "UPDATE audit.file_checkpoint SET status = 'COMPLETED' WHERE source_file_id = 202401"
        )
    finally:
        con.close()
    skip_res = build_staging_plan(
        batch, landing_dir=landing, db_path=db_path, temp_dir=temp_dir
    )
    assert len(skip_res["skipped_files"]) == 1
    assert skip_res["no_op"] is True
