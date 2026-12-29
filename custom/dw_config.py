"""Shared configuration, path resolution, and DuckDB helpers for Phase 2+ ETL."""

from __future__ import annotations

import calendar
import contextlib
import os
import re
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb

REPO_ROOT = Path(__file__).resolve().parent.parent
RULE_VERSION = 1
SOURCE_NAME = "yellow_taxi"
INITIAL_WATERMARK = "2023-12-31 23:59:59"
ANALYSIS_START = "2024-01-01 00:00:00"
ANALYSIS_END = "2026-01-01 00:00:00"
CBD_START = "2025-01-05 00:00:00"
MAX_TRIP_FILES_PER_BATCH = 2

CANONICAL_TRIP_COLS: tuple[str, ...] = (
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
)

YEAR_MONTH_RE = re.compile(r"^(\d{4})-(\d{2})$")


@dataclass(frozen=True)
class DWSettings:
    """Resolved runtime paths and DuckDB tuning settings."""

    duckdb_path: Path
    temp_dir: Path
    memory_limit: str
    landing_dir: Path


def resolve_path(env_name: str, default_relative: str, base_dir: Path = REPO_ROOT) -> Path:
    """Resolve an env-configured path relative to base_dir when not absolute."""
    raw = os.environ.get(env_name, "").strip()
    candidate = Path(raw) if raw else Path(default_relative)
    return candidate if candidate.is_absolute() else (base_dir / candidate)


def get_settings(base_dir: Path = REPO_ROOT) -> DWSettings:
    """Read DuckDB and landing paths from environment variables with repo defaults."""
    return DWSettings(
        duckdb_path=resolve_path("DUCKDB_PATH", "data/duckdb/warehouse.duckdb", base_dir),
        temp_dir=resolve_path("DUCKDB_TEMP_DIR", "data/duckdb/tmp", base_dir),
        memory_limit=os.environ.get("DUCKDB_MEMORY_LIMIT", "6GB").strip() or "6GB",
        landing_dir=resolve_path("LANDING_DIR", "data/landing", base_dir),
    )


def sql_str(value: str) -> str:
    """Quote a SQL string literal safely."""
    return "'" + value.replace("'", "''") + "'"


def sql_ident(name: str) -> str:
    """Quote a SQL identifier safely."""
    return '"' + name.replace('"', '""') + '"'


def connect_duckdb(
    db_path: Path | str | None = None,
    *,
    temp_dir: Path | str | None = None,
    memory_limit: str | None = None,
    read_only: bool = False,
) -> duckdb.DuckDBPyConnection:
    """Open a DuckDB connection with auto-created spill directory and safe settings."""
    settings = get_settings()
    resolved_temp = Path(temp_dir) if temp_dir is not None else settings.temp_dir
    resolved_limit = memory_limit or settings.memory_limit
    if not read_only:
        resolved_temp.mkdir(parents=True, exist_ok=True)

    if db_path is None:
        target = settings.duckdb_path
        if not read_only:
            target.parent.mkdir(parents=True, exist_ok=True)
        target_arg = str(target)
    elif str(db_path) == ":memory:":
        target_arg = ":memory:"
    else:
        target = Path(db_path)
        if not read_only:
            target.parent.mkdir(parents=True, exist_ok=True)
        target_arg = str(target)

    con = duckdb.connect(target_arg, read_only=read_only)
    try:
        con.execute(f"SET memory_limit = {sql_str(resolved_limit)};")
        if not read_only:
            con.execute(f"SET temp_directory = {sql_str(resolved_temp.resolve().as_posix())};")
        con.execute("SET preserve_insertion_order = false;")
    except Exception:
        con.close()
        raise
    return con


def year_month_to_file_id(year_month: str) -> int:
    """Convert 'YYYY-MM' into deterministic integer source_file_id YYYYMM."""
    match = YEAR_MONTH_RE.match(year_month.strip())
    if not match:
        raise ValueError(f"Invalid year_month format: {year_month!r} (expected YYYY-MM)")
    year, month = int(match.group(1)), int(match.group(2))
    if not (1 <= month <= 12):
        raise ValueError(f"Month out of range in year_month: {year_month!r}")
    return year * 100 + month


def month_end_timestamp(year_month: str) -> str:
    """Return inclusive end-of-month timestamp string 'YYYY-MM-DD 23:59:59'."""
    match = YEAR_MONTH_RE.match(year_month.strip())
    if not match:
        raise ValueError(f"Invalid year_month format: {year_month!r} (expected YYYY-MM)")
    year, month = int(match.group(1)), int(match.group(2))
    if not (1 <= month <= 12):
        raise ValueError(f"Month out of range in year_month: {year_month!r}")
    last_day = calendar.monthrange(year, month)[1]
    return f"{year:04d}-{month:02d}-{last_day:02d} 23:59:59"


def utc_now_naive() -> datetime:
    """Return current UTC timestamp without tzinfo for DuckDB TIMESTAMP columns."""
    return datetime.now(UTC).replace(tzinfo=None)


def generate_batch_id(
    con: duckdb.DuckDBPyConnection | None = None,
    now: datetime | None = None,
) -> str:
    """Generate a unique batch ID matching LOAD_yyyymmdd_hhmmss (with suffix if colliding)."""
    ts = now if now is not None else utc_now_naive()
    base = f"LOAD_{ts.strftime('%Y%m%d_%H%M%S')}"
    if con is None:
        return base
    exists = con.execute(
        "SELECT COUNT(*) FROM audit.etl_batch WHERE batch_id = ?",
        [base],
    ).fetchone()[0]
    if not exists:
        return base
    suffix = 1
    while True:
        candidate = f"{base}_{suffix:02d}"
        exists = con.execute(
            "SELECT COUNT(*) FROM audit.etl_batch WHERE batch_id = ?",
            [candidate],
        ).fetchone()[0]
        if not exists:
            return candidate
        suffix += 1


def log_etl_step(
    con: duckdb.DuckDBPyConnection,
    batch_id: str | None,
    step_name: str,
    status: str,
    *,
    row_count: int | None = None,
    error_message: str | None = None,
    started_at: datetime | None = None,
    finished_at: datetime | None = None,
) -> int | None:
    """Append an execution trace row to audit.etl_step_log when batch_id is supplied."""
    if not batch_id:
        return None
    start_ts = started_at or utc_now_naive()
    end_ts = finished_at or utc_now_naive()
    next_id = int(
        con.execute(
            "SELECT COALESCE(MAX(step_log_id), 0) + 1 FROM audit.etl_step_log"
        ).fetchone()[0]
    )
    con.execute(
        """
        INSERT INTO audit.etl_step_log (
            step_log_id,
            batch_id,
            step_name,
            started_at,
            finished_at,
            status,
            row_count,
            error_message
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """,
        [
            next_id,
            batch_id,
            step_name,
            start_ts,
            end_ts,
            status,
            row_count,
            error_message,
        ],
    )
    return next_id


def parse_timestamp_value(value: Any) -> datetime | None:
    """Parse ISO-8601 string or datetime into naive UTC datetime for DuckDB TIMESTAMP."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.astimezone(UTC).replace(tzinfo=None) if value.tzinfo else value
    text = str(value).strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    parsed = datetime.fromisoformat(text)
    return parsed.astimezone(UTC).replace(tzinfo=None) if parsed.tzinfo else parsed


def safe_rollback(con: duckdb.DuckDBPyConnection) -> None:
    """Attempt ROLLBACK without masking the original error if no transaction is active."""
    with contextlib.suppress(duckdb.TransactionException):
        con.execute("ROLLBACK;")


def mark_batch_failed(
    con: duckdb.DuckDBPyConnection,
    batch_id: str | None,
    *,
    finished_at: datetime | None = None,
) -> None:
    """Mark an audit.etl_batch row as FAILED with a UTC finished_at timestamp."""
    if not batch_id:
        return
    con.execute(
        """
        UPDATE audit.etl_batch
        SET status = 'FAILED', finished_at = ?
        WHERE batch_id = ?
        """,
        [finished_at or utc_now_naive(), batch_id],
    )


def find_upstream_dict(
    args: tuple[Any, ...],
    required_key: str,
    *,
    fallback: Any = None,
    label: str = "block",
) -> dict[str, Any]:
    """Locate the upstream Mage payload dict containing required_key across positional args."""
    for arg in args:
        if isinstance(arg, dict) and required_key in arg:
            return arg
    if isinstance(fallback, dict) and (required_key in fallback or fallback == {}):
        return fallback
    raise ValueError(
        f"{label} expected an upstream dict containing key {required_key!r}"
    )
