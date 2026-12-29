"""Read etl.metadata watermark, select <= 2 pending/changed months, and open audit.etl_batch."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from pathlib import Path
from typing import Any

from custom.dw_config import (
    MAX_TRIP_FILES_PER_BATCH,
    RULE_VERSION,
    SOURCE_NAME,
    connect_duckdb,
    generate_batch_id,
    log_etl_step,
    month_end_timestamp,
    safe_rollback,
    utc_now_naive,
    year_month_to_file_id,
)

if "data_loader" not in globals():
    try:
        from mage_ai.data_preparation.decorators import data_loader
    except ImportError:  # Option A: mage-ai runs in Docker, omitted from Windows uv env.
        def data_loader(func: Any) -> Any:
            return func


def select_batch(
    *,
    db_path: Path | str | None = None,
    temp_dir: Path | str | None = None,
    memory_limit: str | None = None,
    source_name: str = SOURCE_NAME,
    max_files: int = MAX_TRIP_FILES_PER_BATCH,
    only_year_months: Sequence[str] | None = None,
    rule_version: int = RULE_VERSION,
) -> dict[str, Any]:
    """Select up to max_files monthly Parquet files needing load and register a RUNNING batch."""
    if max_files < 1:
        raise ValueError(f"max_files must be >= 1, got {max_files}")

    allowed_months = set(only_year_months) if only_year_months is not None else None
    started_at = utc_now_naive()

    con = connect_duckdb(db_path, temp_dir=temp_dir, memory_limit=memory_limit)
    try:
        meta_row = con.execute(
            "SELECT lset, cet FROM etl.metadata WHERE source_name = ?",
            [source_name],
        ).fetchone()
        if meta_row is None:
            raise RuntimeError(
                f"etl.metadata has no row for source_name={source_name!r}; run init_duckdb first."
            )
        lset_before: datetime = meta_row[0]

        candidates = con.execute(
            """
            SELECT
                m.file_name,
                m.year_month,
                m.row_count,
                m.sha256,
                c.status,
                c.sha256 AS checkpoint_sha256
            FROM audit.source_manifest m
            LEFT JOIN audit.file_checkpoint c
                ON c.source_file_id = CAST(
                    strftime(strptime(m.year_month || '-01', '%Y-%m-%d'), '%Y%m') AS INTEGER
                )
            WHERE m.file_type = 'yellow_trip'
              AND m.year_month IS NOT NULL
            ORDER BY m.year_month ASC
            """
        ).fetchall()

        selected_files: list[dict[str, Any]] = []
        for file_name, year_month, row_count, sha256, cp_status, cp_sha256 in candidates:
            ym = str(year_month)
            if allowed_months is not None and ym not in allowed_months:
                continue
            needs_load = (
                cp_status is None
                or str(cp_status) != "COMPLETED"
                or str(cp_sha256) != str(sha256)
            )
            if not needs_load:
                continue
            selected_files.append(
                {
                    "source_file_id": year_month_to_file_id(ym),
                    "file_name": str(file_name),
                    "year_month": ym,
                    "expected_row_count": int(row_count) if row_count is not None else None,
                    "sha256": str(sha256),
                    "prior_status": str(cp_status) if cp_status is not None else None,
                }
            )
            if len(selected_files) >= max_files:
                break

        if selected_files:
            selected_yms = {f["year_month"] for f in selected_files}
            # Advance cet only across the contiguous COMPLETED/selected prefix so out-of-order
            # only_year_months loads never jump past earlier incomplete months.
            contiguous_end: datetime | None = None
            for _fname, year_month, _rc, sha256, cp_status, cp_sha256 in candidates:
                ym = str(year_month)
                is_done_or_selected = (
                    ym in selected_yms
                    or (cp_status is not None and str(cp_status) == "COMPLETED"
                        and str(cp_sha256) == str(sha256))
                )
                if not is_done_or_selected:
                    break
                contiguous_end = datetime.fromisoformat(month_end_timestamp(ym))
            # Never move watermark backwards when reloading a re-published historical month.
            cet = max(lset_before, contiguous_end) if contiguous_end is not None else lset_before
        else:
            cet = lset_before

        batch_status = "RUNNING" if selected_files else "NO_OP"
        batch_finished = None if selected_files else started_at
        batch_id = generate_batch_id(con, started_at)
        con.execute("BEGIN TRANSACTION;")
        try:
            con.execute(
                """
                INSERT INTO audit.etl_batch (
                    batch_id, started_at, finished_at, status, lset_before, cet, rule_version
                )
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    batch_id,
                    started_at,
                    batch_finished,
                    batch_status,
                    lset_before,
                    cet,
                    rule_version,
                ],
            )
            log_etl_step(
                con,
                batch_id,
                "get_lset_cet",
                "SUCCESS",
                row_count=len(selected_files),
                started_at=started_at,
            )
            con.execute("COMMIT;")
        except Exception:
            safe_rollback(con)
            raise
    finally:
        con.close()

    return {
        "batch_id": batch_id,
        "source_name": source_name,
        "lset_before": lset_before.isoformat(sep=" "),
        "cet": cet.isoformat(sep=" "),
        "rule_version": rule_version,
        "max_files": max_files,
        "selected_files": selected_files,
        "no_op": len(selected_files) == 0,
    }


@data_loader
def get_lset_cet(*args: Any, **kwargs: Any) -> dict[str, Any]:
    """Mage AI data_loader block entrypoint for watermark reading and batch selection."""
    return select_batch(
        db_path=kwargs.get("db_path"),
        temp_dir=kwargs.get("temp_dir"),
        memory_limit=kwargs.get("memory_limit"),
        source_name=kwargs.get("source_name", SOURCE_NAME),
        max_files=int(kwargs.get("max_files", MAX_TRIP_FILES_PER_BATCH)),
        only_year_months=kwargs.get("only_year_months"),
        rule_version=int(kwargs.get("rule_version", RULE_VERSION)),
    )
