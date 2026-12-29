"""Initialize the 5-schema DuckDB warehouse, etl.metadata, audit tables, and stage tables."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from custom.dw_config import (
    INITIAL_WATERMARK,
    SOURCE_NAME,
    connect_duckdb,
    get_settings,
    sql_str,
)

if "custom" not in globals():
    try:
        from mage_ai.data_preparation.decorators import custom
    except ImportError:  # Option A: mage-ai runs in Docker, omitted from Windows uv env.
        def custom(func: Any) -> Any:
            return func

SCHEMAS: tuple[str, ...] = ("stage", "dds", "olap", "etl", "audit")

DDL_STATEMENTS: tuple[str, ...] = (
    # etl schema
    """
    CREATE TABLE IF NOT EXISTS etl.metadata (
        source_name VARCHAR PRIMARY KEY,
        lset TIMESTAMP,
        cet TIMESTAMP
    );
    """,
    # audit schema (matches docs/metadata/data_dictionary.md section 4.4)
    """
    CREATE TABLE IF NOT EXISTS audit.etl_batch (
        batch_id VARCHAR PRIMARY KEY,
        started_at TIMESTAMP,
        finished_at TIMESTAMP,
        status VARCHAR,
        lset_before TIMESTAMP,
        cet TIMESTAMP,
        rule_version INTEGER
    );
    """,
    """
    CREATE TABLE IF NOT EXISTS audit.etl_step_log (
        step_log_id BIGINT PRIMARY KEY,
        batch_id VARCHAR REFERENCES audit.etl_batch(batch_id),
        step_name VARCHAR,
        started_at TIMESTAMP,
        finished_at TIMESTAMP,
        status VARCHAR,
        row_count BIGINT,
        error_message VARCHAR
    );
    """,
    """
    CREATE TABLE IF NOT EXISTS audit.source_manifest (
        file_name VARCHAR PRIMARY KEY,
        file_type VARCHAR,
        year_month VARCHAR,
        source_url VARCHAR,
        etag VARCHAR,
        byte_size BIGINT,
        row_count BIGINT,
        column_names VARCHAR,
        sha256 VARCHAR,
        downloaded_at TIMESTAMP
    );
    """,
    """
    CREATE TABLE IF NOT EXISTS audit.file_checkpoint (
        source_file_id INTEGER PRIMARY KEY,
        file_name VARCHAR,
        sha256 VARCHAR,
        status VARCHAR CHECK (status IN ('PENDING', 'STAGED', 'COMPLETED', 'FAILED')),
        batch_id VARCHAR,
        updated_at TIMESTAMP
    );
    """,
    """
    CREATE TABLE IF NOT EXISTS audit.test_log (
        test_log_id BIGINT PRIMARY KEY,
        batch_id VARCHAR REFERENCES audit.etl_batch(batch_id),
        test_name VARCHAR,
        model_name VARCHAR,
        status VARCHAR,
        failures INTEGER,
        execution_time_sec DOUBLE,
        run_at TIMESTAMP
    );
    """,
    """
    CREATE TABLE IF NOT EXISTS audit.duplicate_log (
        source_file_id INTEGER,
        source_row_number BIGINT,
        record_hash VARCHAR,
        kept_source_row_number BIGINT,
        batch_id VARCHAR,
        logged_at TIMESTAMP,
        PRIMARY KEY (source_file_id, source_row_number)
    );
    """,
    # stage schema tables
    """
    CREATE TABLE IF NOT EXISTS stage.yellow_trip (
        VendorID BIGINT,
        tpep_pickup_datetime TIMESTAMP,
        tpep_dropoff_datetime TIMESTAMP,
        passenger_count BIGINT,
        trip_distance DOUBLE,
        RatecodeID BIGINT,
        store_and_fwd_flag VARCHAR,
        PULocationID BIGINT,
        DOLocationID BIGINT,
        payment_type BIGINT,
        fare_amount DOUBLE,
        extra DOUBLE,
        mta_tax DOUBLE,
        tip_amount DOUBLE,
        tolls_amount DOUBLE,
        improvement_surcharge DOUBLE,
        total_amount DOUBLE,
        congestion_surcharge DOUBLE,
        Airport_fee DOUBLE,
        cbd_congestion_fee DOUBLE,
        source_file_id INTEGER,
        source_row_number BIGINT,
        source_batch_id VARCHAR
    );
    """,
    """
    CREATE TABLE IF NOT EXISTS stage.taxi_zone (
        LocationID INTEGER PRIMARY KEY,
        Borough VARCHAR,
        Zone VARCHAR,
        service_zone VARCHAR
    );
    """,
    """
    CREATE TABLE IF NOT EXISTS stage.taxi_zone_shape (
        LocationID INTEGER PRIMARY KEY,
        wkt_epsg4326 VARCHAR,
        geometry_type VARCHAR,
        centroid_lat DOUBLE,
        centroid_lon DOUBLE
    );
    """,
)


def init_duckdb(
    db_path: Path | str | None = None,
    *,
    temp_dir: Path | str | None = None,
    memory_limit: str | None = None,
) -> dict[str, Any]:
    """Create all 5 schemas, metadata/audit/stage tables, and seed initial watermark."""
    settings = get_settings()
    resolved_db = Path(db_path) if db_path is not None else settings.duckdb_path
    resolved_temp = Path(temp_dir) if temp_dir is not None else settings.temp_dir

    con = connect_duckdb(resolved_db, temp_dir=resolved_temp, memory_limit=memory_limit)
    try:
        for schema in SCHEMAS:
            con.execute(f"CREATE SCHEMA IF NOT EXISTS {schema};")
        for stmt in DDL_STATEMENTS:
            con.execute(stmt)
        con.execute(
            f"""
            INSERT INTO etl.metadata (source_name, lset, cet)
            VALUES ({sql_str(SOURCE_NAME)}, TIMESTAMP {sql_str(INITIAL_WATERMARK)},
                    TIMESTAMP {sql_str(INITIAL_WATERMARK)})
            ON CONFLICT (source_name) DO NOTHING;
            """
        )
        lset_row = con.execute(
            "SELECT lset, cet FROM etl.metadata WHERE source_name = ?",
            [SOURCE_NAME],
        ).fetchone()
    finally:
        con.close()

    return {
        "duckdb_path": str(resolved_db),
        "temp_dir": str(resolved_temp),
        "schemas": list(SCHEMAS),
        "source_name": SOURCE_NAME,
        "lset": lset_row[0].isoformat(sep=" ") if lset_row and lset_row[0] else None,
        "cet": lset_row[1].isoformat(sep=" ") if lset_row and lset_row[1] else None,
    }


@custom
def init_warehouse(*args: Any, **kwargs: Any) -> dict[str, Any]:
    """Mage AI custom block entrypoint for warehouse initialization."""
    return init_duckdb(
        db_path=kwargs.get("db_path"),
        temp_dir=kwargs.get("temp_dir"),
        memory_limit=kwargs.get("memory_limit"),
    )
