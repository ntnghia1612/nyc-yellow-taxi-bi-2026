"""Phase 3 tests: dbt test gate, watermark commit, FI-01..FI-04 recovery, and Mage DAG order."""

from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
import zipfile
from datetime import datetime
from pathlib import Path

import geopandas as gpd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import yaml
from shapely.geometry import Polygon

from custom.commit_watermark import commit_watermark, commit_watermark_block
from custom.dw_config import INITIAL_WATERMARK, REPO_ROOT, connect_duckdb, utc_now_naive
from custom.init_duckdb import init_duckdb
from custom.log_dbt_test_results import log_dbt_test_results
from data_exporters.duckdbloader import stage_batch_to_duckdb
from data_loaders.get_lset_cet import select_batch
from data_loaders.load_manifest import sync_manifest
from data_loaders.load_reference_data import load_reference_tables
from data_loaders.load_yellow_trips import build_staging_plan
from script.run_pipeline_local import run_pipeline
from transformers.clean_stage import clean_stage


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _trip(pickup: datetime, dropoff: datetime, **overrides: object) -> dict[str, object]:
    row: dict[str, object] = {
        "VendorID": 2,
        "tpep_pickup_datetime": pickup,
        "tpep_dropoff_datetime": dropoff,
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
    table = pa.table(
        {name: [r.get(name) for r in rows] for name, _ in fields},
        schema=pa.schema(fields),
    )
    pq.write_table(table, path)
    return _sha256(path), len(rows), [name for name, _ in fields]


def _build_phase3_fixture(tmp_path: Path) -> tuple[Path, Path, Path, Path]:
    landing = tmp_path / "landing"
    landing.mkdir()
    db_path = tmp_path / "duckdb" / "warehouse.duckdb"
    temp_dir = tmp_path / "duckdb" / "tmp"
    manifest_path = landing / "source_manifest.json"

    lookup_csv = landing / "taxi_zone_lookup.csv"
    lookup_csv.write_text(
        "\n".join(
            [
                '"LocationID","Borough","Zone","service_zone"',
                '1,"EWR","Newark Airport","EWR"',
                '132,"Queens","JFK Airport","Airports"',
                '161,"Manhattan","Midtown Center","Yellow Zone"',
                '264,"Unknown","N/A","N/A"',
                '265,"N/A","Outside of NYC","N/A"',
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    poly1 = Polygon([(980000, 190000), (981000, 190000), (981000, 191000), (980000, 191000)])
    poly2 = Polygon([(982000, 190000), (983000, 190000), (983000, 191000), (982000, 191000)])
    poly3 = Polygon([(984000, 190000), (985000, 190000), (985000, 191000), (984000, 191000)])
    gdf = gpd.GeoDataFrame(
        {"LocationID": [1, 132, 161]},
        geometry=[poly1, poly2, poly3],
        crs="EPSG:2263",
    )
    shp_dir = landing / "_shp"
    shp_dir.mkdir()
    gdf.to_file(shp_dir / "taxi_zones.shp")
    zones_zip = landing / "taxi_zones.zip"
    with zipfile.ZipFile(zones_zip, "w") as zf:
        for p in shp_dir.iterdir():
            zf.write(p, arcname=f"taxi_zones/{p.name}")

    entries: list[dict[str, object]] = [
        {
            "file_name": lookup_csv.name,
            "file_type": "taxi_zone_lookup",
            "year_month": None,
            "source_url": "https://example.com/lookup.csv",
            "etag": None,
            "byte_size": lookup_csv.stat().st_size,
            "row_count": 5,
            "column_names": ["LocationID", "Borough", "Zone", "service_zone"],
            "sha256": _sha256(lookup_csv),
            "downloaded_at": "2026-01-01T00:00:00Z",
        },
        {
            "file_name": zones_zip.name,
            "file_type": "taxi_zones_boundary",
            "year_month": None,
            "source_url": "https://example.com/zones.zip",
            "etag": None,
            "byte_size": zones_zip.stat().st_size,
            "row_count": None,
            "column_names": None,
            "sha256": _sha256(zones_zip),
            "downloaded_at": "2026-01-01T00:00:00Z",
        },
    ]

    jan_rows = [
        _trip(datetime(2024, 1, 5, 8, 0, 0), datetime(2024, 1, 5, 8, 10, 0)),
        # Exact DQ01 duplicate of row 1
        _trip(datetime(2024, 1, 5, 8, 0, 0), datetime(2024, 1, 5, 8, 10, 0)),
        # DQ13 source Unknown codes (99, 5, 264)
        _trip(
            datetime(2024, 1, 6, 9, 0, 0),
            datetime(2024, 1, 6, 9, 10, 0),
            RatecodeID=99,
            payment_type=5,
            PULocationID=264,
            DOLocationID=264,
        ),
        # DQ10 speed > 80 mph still dropoff_eligible
        _trip(
            datetime(2024, 1, 7, 10, 0, 0),
            datetime(2024, 1, 7, 10, 5, 0),
            trip_distance=10.0,
        ),
        # DQ03 out-of-window pickup
        _trip(datetime(2023, 12, 31, 23, 55, 0), datetime(2024, 1, 1, 0, 5, 0)),
    ]
    feb_rows = [
        # Out-of-range dropoff (2026-01-05) -> dropoff_date_key = 0
        _trip(
            datetime(2024, 2, 29, 23, 50, 0),
            datetime(2026, 1, 5, 0, 10, 0),
        ),
        # Flex Fare co-missing (DQ09 strict=NULL, known=2.50)
        _trip(
            datetime(2024, 2, 10, 12, 0, 0),
            datetime(2024, 2, 10, 12, 10, 0),
            payment_type=0,
            passenger_count=None,
            RatecodeID=None,
            store_and_fwd_flag=None,
            congestion_surcharge=None,
            Airport_fee=None,
            extra=0.0,
            mta_tax=0.5,
            tip_amount=0.0,
            tolls_amount=0.0,
            improvement_surcharge=1.0,
            fare_amount=10.0,
            total_amount=14.0,
        ),
    ]
    for fname, ym, rows in [
        ("yellow_tripdata_2024-01.parquet", "2024-01", jan_rows),
        ("yellow_tripdata_2024-02.parquet", "2024-02", feb_rows),
    ]:
        fpath = landing / fname
        sha, rcnt, cols = _write_parquet(fpath, rows)
        entries.append(
            {
                "file_name": fname,
                "file_type": "yellow_trip",
                "year_month": ym,
                "source_url": f"https://example.com/{fname}",
                "etag": None,
                "byte_size": fpath.stat().st_size,
                "row_count": rcnt,
                "column_names": cols,
                "sha256": sha,
                "downloaded_at": "2026-01-01T00:00:00Z",
            }
        )

    manifest_path.write_text(json.dumps({"schema_version": 1, "files": entries}), encoding="utf-8")
    return landing, db_path, temp_dir, manifest_path


def _run_dbt_cmd(
    args: list[str],
    db_path: Path,
    temp_dir: Path,
    target_path: Path,
) -> subprocess.CompletedProcess[str]:
    env = os.environ.copy()
    env["DUCKDB_PATH"] = str(db_path.resolve())
    env["DUCKDB_TEMP_DIR"] = str(temp_dir.resolve())
    env["DUCKDB_MEMORY_LIMIT"] = "2GB"
    cmd = [
        sys.executable,
        "-m",
        "dbt.cli.main",
        *args,
        "--project-dir",
        str(REPO_ROOT / "dbt_transformer"),
        "--profiles-dir",
        str(REPO_ROOT / "dbt_transformer"),
        "--target-path",
        str(target_path.resolve()),
    ]
    return subprocess.run(cmd, cwd=str(REPO_ROOT), env=env, text=True, capture_output=True)


def test_fi01_fi02_fi03_fi04_full_dbt_and_recovery(tmp_path: Path) -> None:
    landing, db_path, temp_dir, manifest_path = _build_phase3_fixture(tmp_path)
    target_dir = tmp_path / "dbt_target"

    init_duckdb(db_path=db_path, temp_dir=temp_dir)
    sync_manifest(manifest_path, db_path=db_path, temp_dir=temp_dir)
    load_reference_tables(landing_dir=landing, db_path=db_path, temp_dir=temp_dir)

    # FI-01: mid-stage crash on 2024-02 rolls back 2024-02 and leaves lset untouched.
    b1 = select_batch(db_path=db_path, temp_dir=temp_dir)
    p1 = clean_stage(
        build_staging_plan(b1, landing_dir=landing, db_path=db_path, temp_dir=temp_dir)
    )

    def _boom(fid: int, point: str) -> None:
        if fid == 202402 and point == "after_raw_insert":
            raise RuntimeError("FI-01 crash")

    with pytest.raises(RuntimeError, match="FI-01 crash"):
        stage_batch_to_duckdb(p1, db_path=db_path, temp_dir=temp_dir, fault_hook=_boom)

    con = connect_duckdb(db_path, temp_dir=temp_dir, read_only=True)
    try:
        assert con.execute(
            "SELECT COUNT(*) FROM stage.yellow_trip WHERE source_file_id = 202402"
        ).fetchone()[0] == 0
        assert con.execute(
            "SELECT lset FROM etl.metadata"
        ).fetchone()[0].isoformat(sep=" ") == INITIAL_WATERMARK
    finally:
        con.close()

    # Recover staging cleanly.
    b2 = select_batch(db_path=db_path, temp_dir=temp_dir)
    p2 = clean_stage(
        build_staging_plan(b2, landing_dir=landing, db_path=db_path, temp_dir=temp_dir)
    )
    stage_batch_to_duckdb(p2, db_path=db_path, temp_dir=temp_dir)

    # Build full dbt DW + tests.
    for args in (["seed"], ["snapshot"], ["run"]):
        proc = _run_dbt_cmd(args, db_path, temp_dir, target_dir)
        assert proc.returncode == 0, f"dbt {args} failed:\n{proc.stdout}\n{proc.stderr}"

    # FI-02: real mid-fact failure (corrupt stage.clean_trip schema) keeps prior Fact & lset intact.
    con = connect_duckdb(db_path, temp_dir=temp_dir)
    try:
        fact_before_fi02 = int(con.execute("SELECT COUNT(*) FROM dds.fact_taxi_trip").fetchone()[0])
        assert fact_before_fi02 == 5  # 7 raw - 1 DQ01 - 1 DQ03
        con.execute("DROP TABLE stage.clean_trip;")
        con.execute("CREATE TABLE stage.clean_trip (broken_col INT);")
    finally:
        con.close()
    proc_fail_fact = _run_dbt_cmd(
        ["run", "--select", "fact_taxi_trip"],
        db_path,
        temp_dir,
        target_dir,
    )
    assert proc_fail_fact.returncode != 0
    con = connect_duckdb(db_path, temp_dir=temp_dir, read_only=True)
    try:
        assert con.execute("SELECT COUNT(*) FROM dds.fact_taxi_trip").fetchone()[0] == 5
        assert con.execute(
            "SELECT DISTINCT status FROM audit.file_checkpoint ORDER BY 1"
        ).fetchall() == [("STAGED",)]
        assert con.execute(
            "SELECT lset FROM etl.metadata"
        ).fetchone()[0].isoformat(sep=" ") == INITIAL_WATERMARK
    finally:
        con.close()

    # FI-03a: artificial WARN result MUST also be blocked by default strict gate (100% PASS).
    warn_rr = tmp_path / "warn_run_results.json"
    warn_rr.write_text(
        json.dumps(
            {
                "results": [
                    {
                        "unique_id": "test.nyc_taxi_bi.fake_warn",
                        "status": "warn",
                        "failures": 1,
                        "execution_time": 0.02,
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    warn_gate = log_dbt_test_results(
        b2["batch_id"],
        run_results_path=warn_rr,
        manifest_path=target_dir / "manifest.json",
        db_path=db_path,
        temp_dir=temp_dir,
        fail_on_error=False,
    )
    assert warn_gate["all_passed"] is False and warn_gate["warned_tests"] == 1
    with pytest.raises(RuntimeError, match="Watermark commit blocked"):
        commit_watermark(b2["batch_id"], db_path=db_path, temp_dir=temp_dir)

    # FI-03b: real failing dbt test (corrupt total_amount_ex_cbd -> NULL on 1 row) blocks commit.
    con = connect_duckdb(db_path, temp_dir=temp_dir)
    try:
        con.execute(
            "UPDATE dds.fact_taxi_trip SET total_amount_ex_cbd = NULL "
            "WHERE source_file_id = 202402 AND source_row_number = 1"
        )
    finally:
        con.close()
    real_fail = _run_dbt_cmd(
        ["test", "--select", "dq15_cbd_ex_cbd_math"], db_path, temp_dir, target_dir
    )
    assert real_fail.returncode != 0
    real_fail_gate = log_dbt_test_results(
        b2["batch_id"],
        run_results_path=target_dir / "run_results.json",
        manifest_path=target_dir / "manifest.json",
        db_path=db_path,
        temp_dir=temp_dir,
        fail_on_error=False,
    )
    assert real_fail_gate["all_passed"] is False
    with pytest.raises(RuntimeError, match="Refusing to commit watermark"):
        commit_watermark_block(real_fail_gate, db_path=db_path, temp_dir=temp_dir)

    con = connect_duckdb(db_path, temp_dir=temp_dir, read_only=True)
    try:
        assert con.execute(
            "SELECT lset FROM etl.metadata"
        ).fetchone()[0].isoformat(sep=" ") == INITIAL_WATERMARK
        assert con.execute(
            "SELECT DISTINCT status FROM audit.file_checkpoint ORDER BY 1"
        ).fetchall() == [("STAGED",)]
    finally:
        con.close()

    # Run real organic dbt test suite (all INV-01..06, DQ09, DQ15, SCD2, generics) on fresh batch.
    b3 = select_batch(db_path=db_path, temp_dir=temp_dir)
    p3 = clean_stage(
        build_staging_plan(b3, landing_dir=landing, db_path=db_path, temp_dir=temp_dir)
    )
    stage_batch_to_duckdb(p3, db_path=db_path, temp_dir=temp_dir)
    before_fact_utc = utc_now_naive()
    assert _run_dbt_cmd(["run", "--select", "fact_taxi_trip", "path:model/olap"],
                        db_path, temp_dir, target_dir).returncode == 0
    after_fact_utc = utc_now_naive()
    test_proc = _run_dbt_cmd(["test"], db_path, temp_dir, target_dir)
    assert test_proc.returncode == 0, f"dbt test failed:\n{test_proc.stdout}\n{test_proc.stderr}"

    pass_gate = log_dbt_test_results(
        b3["batch_id"],
        run_results_path=target_dir / "run_results.json",
        manifest_path=target_dir / "manifest.json",
        db_path=db_path,
        temp_dir=temp_dir,
        fail_on_error=True,
    )
    assert pass_gate["all_passed"] is True
    assert pass_gate["total_tests"] > 40

    committed = commit_watermark_block(pass_gate, db_path=db_path, temp_dir=temp_dir)
    assert committed["lset_committed"] == "2024-02-29 23:59:59"
    assert committed["completed_file_ids"] == [202401, 202402]

    # FI-04: TLC re-publish modifies 2024-01 sha256 (drops duplicate row + adds 1 clean row).
    jan_path = landing / "yellow_tripdata_2024-01.parquet"
    new_jan_rows = [
        _trip(datetime(2024, 1, 10, 8, 0, 0), datetime(2024, 1, 10, 8, 12, 0)),
    ]
    new_sha, new_cnt, new_cols = _write_parquet(jan_path, new_jan_rows)
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    for entry in manifest["files"]:
        if entry["file_name"] == "yellow_tripdata_2024-01.parquet":
            entry["sha256"] = new_sha
            entry["row_count"] = new_cnt
            entry["column_names"] = new_cols
            entry["byte_size"] = jan_path.stat().st_size
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")

    sync_manifest(manifest_path, db_path=db_path, temp_dir=temp_dir)
    b4 = select_batch(db_path=db_path, temp_dir=temp_dir)
    assert [f["year_month"] for f in b4["selected_files"]] == ["2024-01"]
    assert b4["cet"] == "2024-02-29 23:59:59"  # never moves watermark backwards

    p4 = clean_stage(
        build_staging_plan(b4, landing_dir=landing, db_path=db_path, temp_dir=temp_dir)
    )
    stage_batch_to_duckdb(p4, db_path=db_path, temp_dir=temp_dir)
    assert _run_dbt_cmd(["run", "--select", "fact_taxi_trip", "path:model/olap"],
                        db_path, temp_dir, target_dir).returncode == 0
    assert _run_dbt_cmd(["test"], db_path, temp_dir, target_dir).returncode == 0
    gate4 = log_dbt_test_results(
        b4["batch_id"],
        run_results_path=target_dir / "run_results.json",
        manifest_path=target_dir / "manifest.json",
        db_path=db_path,
        temp_dir=temp_dir,
        fail_on_error=True,
    )
    commit_watermark_block(gate4, db_path=db_path, temp_dir=temp_dir)

    con = connect_duckdb(db_path, temp_dir=temp_dir, read_only=True)
    try:
        assert con.execute(
            "SELECT COUNT(*) FROM stage.yellow_trip WHERE source_file_id = 202401"
        ).fetchone()[0] == 1
        assert con.execute(
            "SELECT COUNT(*) FROM dds.fact_taxi_trip WHERE source_file_id = 202401"
        ).fetchone()[0] == 1
        assert con.execute(
            "SELECT COUNT(*) FROM audit.duplicate_log WHERE source_file_id = 202401"
        ).fetchone()[0] == 0
        assert con.execute(
            "SELECT COUNT(*) FROM dds.fact_taxi_trip"
        ).fetchone()[0] == 3  # 1 (Jan) + 2 (Feb)
        assert con.execute("SELECT COUNT(*) FROM dds.dim_date").fetchone()[0] == 733
        assert con.execute("SELECT COUNT(*) FROM dds.dim_time").fetchone()[0] == 1441
        assert con.execute("SELECT COUNT(*) FROM dds.dim_location").fetchone()[0] == 6
        assert con.execute("SELECT COUNT(*) FROM dds.dim_location_geometry").fetchone()[0] == 3
        assert con.execute("SELECT COUNT(*) FROM dds.dim_trip_profile").fetchone()[0] == 73
        # Out-of-range dropoff (2026-01-05) safely mapped to dropoff_date_key = 0
        assert con.execute(
            "SELECT COUNT(*) FROM dds.fact_taxi_trip WHERE dropoff_date_key = 0"
        ).fetchone()[0] == 1
        # Verify dw_created_at was written as naive UTC (not local UTC+7).
        dw_ts = con.execute(
            "SELECT dw_created_at FROM dds.fact_taxi_trip WHERE source_file_id = 202402 LIMIT 1"
        ).fetchone()[0]
        assert before_fact_utc <= dw_ts <= after_fact_utc
    finally:
        con.close()


def test_commit_all_staged_respects_contiguous_prefix_and_preserves_batch_id(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "gap.duckdb"
    temp_dir = tmp_path / "tmp"
    init_duckdb(db_path=db_path, temp_dir=temp_dir)
    con = connect_duckdb(db_path, temp_dir=temp_dir)
    try:
        ts = datetime(2026, 1, 1, 0, 0, 0)
        con.executemany(
            """
            INSERT INTO audit.source_manifest
            VALUES (?, 'yellow_trip', ?, 'https://x', NULL, 10, 1, '[]', ?, ?)
            """,
            [
                ("yellow_tripdata_2024-01.parquet", "2024-01", "sha_jan", ts),
                ("yellow_tripdata_2024-02.parquet", "2024-02", "sha_feb", ts),
                ("yellow_tripdata_2024-03.parquet", "2024-03", "sha_mar", ts),
            ],
        )
        con.executemany(
            "INSERT INTO audit.etl_batch VALUES (?, ?, NULL, 'STAGED', ?, ?, 1)",
            [
                ("LOAD_A", ts, ts, datetime(2024, 1, 31, 23, 59, 59)),
                ("LOAD_B", ts, ts, datetime(2024, 3, 31, 23, 59, 59)),
            ],
        )
        con.executemany(
            "INSERT INTO audit.file_checkpoint VALUES (?, ?, ?, ?, ?, ?)",
            [
                (202401, "yellow_tripdata_2024-01.parquet", "sha_jan", "STAGED", "LOAD_A", ts),
                (
                    202402,
                    "yellow_tripdata_2024-02.parquet",
                    "sha_feb",
                    "PENDING",
                    "MANIFEST_SYNC",
                    ts,
                ),
                (202403, "yellow_tripdata_2024-03.parquet", "sha_mar", "STAGED", "LOAD_B", ts),
            ],
        )
        con.execute(
            "INSERT INTO audit.test_log VALUES (1, 'LOAD_B', 't1', 'm1', 'PASS', 0, 0.1, ?)",
            [ts],
        )
    finally:
        con.close()

    res = commit_watermark(
        "LOAD_B", commit_all_staged=True, db_path=db_path, temp_dir=temp_dir
    )
    assert res["completed_file_ids"] == [202401]
    assert res["lset_committed"] == "2024-01-31 23:59:59"

    con = connect_duckdb(db_path, temp_dir=temp_dir, read_only=True)
    try:
        cps = con.execute(
            "SELECT source_file_id, status, batch_id FROM audit.file_checkpoint ORDER BY 1"
        ).fetchall()
        assert cps == [
            (202401, "COMPLETED", "LOAD_A"),  # preserved original staging batch_id!
            (202402, "PENDING", "MANIFEST_SYNC"),
            (202403, "STAGED", "LOAD_B"),  # NOT marked COMPLETED past the gap!
        ]
        batch_a = con.execute(
            "SELECT status FROM audit.etl_batch WHERE batch_id = 'LOAD_A'"
        ).fetchone()[0]
        assert batch_a == "COMPLETED"
    finally:
        con.close()


def test_runner_validates_cli_args() -> None:
    with pytest.raises(ValueError, match="batch_size"):
        run_pipeline(batch_size=0)
    with pytest.raises(ValueError, match="max_batches"):
        run_pipeline(max_batches=0)
    with pytest.raises(ValueError, match="Month out of range"):
        run_pipeline(only_year_months=["2024-13"])


def test_mage_dag_metadata_enforces_watermark_order() -> None:
    dag_path = REPO_ROOT / "pipelines" / "nyc_taxi_bi_pipeline" / "metadata.yaml"
    dag = yaml.safe_load(dag_path.read_text(encoding="utf-8"))
    blocks = {b["uuid"]: b for b in dag["blocks"]}

    expected = {
        "init_duckdb",
        "load_manifest",
        "get_lset_cet",
        "load_reference_data",
        "load_yellow_trips",
        "clean_stage",
        "duckdbloader",
        "dbt_seed",
        "dbt_snapshot",
        "dbt_run_dds",
        "dbt_run_olap",
        "dbt_test",
        "log_dbt_test_results",
        "commit_watermark",
    }
    assert expected.issubset(blocks.keys())
    # Assert bidirectional upstream/downstream symmetry across all blocks.
    for uuid, blk in blocks.items():
        for up in blk["upstream_blocks"]:
            assert uuid in blocks[up]["downstream_blocks"], f"{up} missing downstream {uuid}"
        for down in blk["downstream_blocks"]:
            assert uuid in blocks[down]["upstream_blocks"], f"{down} missing upstream {uuid}"
        if blk["type"] == "custom":
            assert blk["language"] == "python"
            assert (REPO_ROOT / "custom" / f"{uuid}.py").exists(), f"Missing custom/{uuid}.py"
    assert "duckdbloader" in blocks["dbt_seed"]["upstream_blocks"]
    assert "dbt_snapshot" in blocks["dbt_run_dds"]["upstream_blocks"]
    assert "dbt_run_dds" in blocks["dbt_run_olap"]["upstream_blocks"]
    assert "dbt_run_olap" in blocks["dbt_test"]["upstream_blocks"]
    assert "dbt_test" in blocks["log_dbt_test_results"]["upstream_blocks"]
    assert blocks["commit_watermark"]["upstream_blocks"] == ["log_dbt_test_results"]
