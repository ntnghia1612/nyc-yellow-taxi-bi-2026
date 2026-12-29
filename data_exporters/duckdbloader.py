"""Transactional DuckDB staging exporter (sets STAGED only; NEVER advances etl.metadata.lset)."""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import Any

from custom.dw_config import (
    RULE_VERSION,
    connect_duckdb,
    find_upstream_dict,
    log_etl_step,
    mark_batch_failed,
    safe_rollback,
    utc_now_naive,
)
from transformers.clean_stage import (
    build_clean_stage_table,
    build_dq01_duplicate_log_sql,
    build_raw_insert_sql,
)

if "data_exporter" not in globals():
    try:
        from mage_ai.data_preparation.decorators import data_exporter
    except ImportError:  # Option A: mage-ai runs in Docker, omitted from Windows uv env.
        def data_exporter(func: Any) -> Any:
            return func


def stage_batch_to_duckdb(
    staging_plan: dict[str, Any],
    *,
    db_path: Path | str | None = None,
    temp_dir: Path | str | None = None,
    memory_limit: str | None = None,
    fault_hook: Callable[[int, str], None] | None = None,
) -> dict[str, Any]:
    """Load planned Parquet files into stage.yellow_trip, audit.duplicate_log, and stage.clean_trip.

    Guarantees:
      - Per-file transactional DELETE + INSERT on stage.yellow_trip and audit.duplicate_log.
      - Phase 3 dbt incremental loads MUST also DELETE FROM dds.fact_taxi_trip
        WHERE source_file_id = ? when a file is re-published.
      - Marks audit.file_checkpoint.status = 'STAGED' only (never 'COMPLETED').
      - Never updates etl.metadata.lset (reserved exclusively for custom/commit_watermark.py).
    """
    started_at = utc_now_naive()
    batch_id = str(staging_plan.get("batch_id") or "")
    rule_version = int(staging_plan.get("rule_version", RULE_VERSION))
    files_to_stage = list(staging_plan.get("files_to_stage", []))

    if not files_to_stage:
        if batch_id:
            con = connect_duckdb(db_path, temp_dir=temp_dir, memory_limit=memory_limit)
            try:
                now_ts = utc_now_naive()
                con.execute(
                    """
                    UPDATE audit.etl_batch
                    SET status = 'NO_OP', finished_at = ?
                    WHERE batch_id = ? AND status = 'RUNNING'
                    """,
                    [now_ts, batch_id],
                )
                log_etl_step(
                    con,
                    batch_id,
                    "duckdbloader",
                    "NO_OP",
                    row_count=0,
                    started_at=started_at,
                    finished_at=now_ts,
                )
            finally:
                con.close()
        return {
            "batch_id": batch_id,
            "rule_version": rule_version,
            "staged_files": [],
            "raw_rows_loaded": 0,
            "dq01_duplicates_logged": 0,
            "clean_trip_rows": 0,
            "status": "NO_OP",
        }

    staged_files: list[dict[str, Any]] = []
    staged_file_ids: list[int] = []
    total_raw_rows = 0
    total_dups_logged = 0

    con = connect_duckdb(db_path, temp_dir=temp_dir, memory_limit=memory_limit)
    try:
        for item in files_to_stage:
            source_file_id = int(item["source_file_id"])
            file_name = str(item["file_name"])
            file_path = Path(str(item["file_path"]))
            sha256 = str(item["sha256"])
            file_started = utc_now_naive()

            con.execute("BEGIN TRANSACTION;")
            try:
                con.execute(
                    "DELETE FROM audit.duplicate_log WHERE source_file_id = ?",
                    [source_file_id],
                )
                con.execute(
                    "DELETE FROM stage.yellow_trip WHERE source_file_id = ?",
                    [source_file_id],
                )
                raw_sql = build_raw_insert_sql(file_path, source_file_id, batch_id)
                raw_count = int(con.execute(raw_sql).fetchone()[0])

                if fault_hook is not None:
                    fault_hook(source_file_id, "after_raw_insert")

                dup_sql = build_dq01_duplicate_log_sql(source_file_id, batch_id)
                dup_count = int(con.execute(dup_sql).fetchone()[0])

                # Intentionally set STAGED only (never COMPLETED; never update etl.metadata.lset).
                con.execute(
                    """
                    INSERT INTO audit.file_checkpoint (
                        source_file_id, file_name, sha256, status, batch_id, updated_at
                    )
                    VALUES (?, ?, ?, 'STAGED', ?, ?)
                    ON CONFLICT (source_file_id) DO UPDATE SET
                        file_name = EXCLUDED.file_name,
                        sha256 = EXCLUDED.sha256,
                        status = 'STAGED',
                        batch_id = EXCLUDED.batch_id,
                        updated_at = EXCLUDED.updated_at
                    """,
                    [source_file_id, file_name, sha256, batch_id, utc_now_naive()],
                )
                log_etl_step(
                    con,
                    batch_id,
                    f"stage_file_{source_file_id}",
                    "SUCCESS",
                    row_count=raw_count,
                    started_at=file_started,
                )
                con.execute("COMMIT;")
            except Exception as exc:
                safe_rollback(con)
                now_ts = utc_now_naive()
                con.execute(
                    """
                    INSERT INTO audit.file_checkpoint (
                        source_file_id, file_name, sha256, status, batch_id, updated_at
                    )
                    VALUES (?, ?, ?, 'FAILED', ?, ?)
                    ON CONFLICT (source_file_id) DO UPDATE SET
                        file_name = EXCLUDED.file_name,
                        sha256 = EXCLUDED.sha256,
                        status = 'FAILED',
                        batch_id = EXCLUDED.batch_id,
                        updated_at = EXCLUDED.updated_at
                    """,
                    [source_file_id, file_name, sha256, batch_id, now_ts],
                )
                log_etl_step(
                    con,
                    batch_id,
                    f"stage_file_{source_file_id}",
                    "FAILED",
                    error_message=str(exc),
                    started_at=file_started,
                )
                mark_batch_failed(con, batch_id, finished_at=now_ts)
                raise

            staged_file_ids.append(source_file_id)
            total_raw_rows += raw_count
            total_dups_logged += dup_count
            staged_files.append(
                {
                    "source_file_id": source_file_id,
                    "file_name": file_name,
                    "raw_rows": raw_count,
                    "dq01_duplicates": dup_count,
                    "status": "STAGED",
                }
            )

        clean_started = utc_now_naive()
        try:
            clean_rows = build_clean_stage_table(
                con,
                staged_file_ids,
                rule_version=rule_version,
            )
            log_etl_step(
                con,
                batch_id,
                "build_clean_stage",
                "SUCCESS",
                row_count=clean_rows,
                started_at=clean_started,
            )
        except Exception as exc:
            log_etl_step(
                con,
                batch_id,
                "build_clean_stage",
                "FAILED",
                error_message=str(exc),
                started_at=clean_started,
            )
            mark_batch_failed(con, batch_id)
            raise

        if batch_id:
            # Mark batch STAGED (not COMPLETED) until Phase 3 dbt test + commit_watermark.py pass.
            con.execute(
                "UPDATE audit.etl_batch SET status = 'STAGED' WHERE batch_id = ?",
                [batch_id],
            )
            log_etl_step(
                con,
                batch_id,
                "duckdbloader",
                "SUCCESS",
                row_count=clean_rows,
                started_at=started_at,
            )
    finally:
        con.close()

    return {
        "batch_id": batch_id,
        "rule_version": rule_version,
        "staged_files": staged_files,
        "raw_rows_loaded": total_raw_rows,
        "dq01_duplicates_logged": total_dups_logged,
        "clean_trip_rows": clean_rows,
        "status": "STAGED",
    }


@data_exporter
def export_to_duckdb(data: dict[str, Any], *args: Any, **kwargs: Any) -> dict[str, Any]:
    """Mage AI data_exporter block entrypoint for DuckDB staging."""
    upstream = find_upstream_dict(
        (data, *args),
        "files_to_stage",
        fallback=kwargs.get("staging_plan"),
        label="export_to_duckdb",
    )
    return stage_batch_to_duckdb(
        upstream,
        db_path=kwargs.get("db_path"),
        temp_dir=kwargs.get("temp_dir"),
        memory_limit=kwargs.get("memory_limit"),
    )
