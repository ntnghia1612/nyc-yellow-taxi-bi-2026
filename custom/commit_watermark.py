"""Atomic post-test watermark committer (ONLY runs after dbt snapshot, run, and test pass)."""

from __future__ import annotations

from datetime import datetime
from pathlib import Path
from typing import Any

from custom.dw_config import (
    SOURCE_NAME,
    connect_duckdb,
    find_upstream_dict,
    log_etl_step,
    month_end_timestamp,
    safe_rollback,
    utc_now_naive,
)

if "custom" not in globals():
    try:
        from mage_ai.data_preparation.decorators import custom
    except ImportError:  # Option A: mage-ai runs in Docker, omitted from Windows uv env.
        def custom(func: Any) -> Any:
            return func


def commit_watermark(
    batch_id: str,
    *,
    source_name: str = SOURCE_NAME,
    commit_all_staged: bool = False,
    db_path: Path | str | None = None,
    temp_dir: Path | str | None = None,
    memory_limit: str | None = None,
) -> dict[str, Any]:
    """Advance etl.metadata.lset and mark checkpoints COMPLETED strictly after dbt test pass."""
    if not batch_id:
        raise ValueError("commit_watermark requires a non-empty batch_id")

    started_at = utc_now_naive()
    con = connect_duckdb(db_path, temp_dir=temp_dir, memory_limit=memory_limit)
    try:
        # Double gate: verify audit.test_log has >0 rows for batch_id and ZERO non-PASS/WARN rows.
        gate_row = con.execute(
            """
            SELECT
                COUNT(*) AS total_tests,
                COUNT(*) FILTER (WHERE status NOT IN ('PASS', 'WARN')) AS failing_tests
            FROM audit.test_log
            WHERE batch_id = ?
            """,
            [batch_id],
        ).fetchone()
        total_tests = int(gate_row[0])
        failing_tests = int(gate_row[1])
        if total_tests == 0 or failing_tests > 0:
            raise RuntimeError(
                f"Watermark commit blocked for batch {batch_id}: "
                f"total_tests={total_tests}, failing_tests={failing_tests}."
            )

        batch_row = con.execute(
            """
            SELECT status, lset_before, cet
            FROM audit.etl_batch
            WHERE batch_id = ?
            """,
            [batch_id],
        ).fetchone()
        if batch_row is None:
            raise ValueError(f"Unknown batch_id in audit.etl_batch: {batch_id!r}")
        batch_status, _lset_before, batch_cet = batch_row
        if str(batch_status) == "FAILED":
            raise RuntimeError(f"Cannot commit watermark for FAILED batch {batch_id}")

        meta_row = con.execute(
            "SELECT lset, cet FROM etl.metadata WHERE source_name = ?",
            [source_name],
        ).fetchone()
        if meta_row is None:
            raise RuntimeError(f"etl.metadata row missing for source_name={source_name!r}")
        current_lset: datetime = meta_row[0]
        current_cet: datetime = meta_row[1]

        new_lset = max(current_lset, batch_cet)
        new_cet = max(current_cet, batch_cet)
        if commit_all_staged:
            # Deferred-OLAP backfill commits all STAGED months atomically; compute the
            # contiguous end-of-month across COMPLETED/STAGED months matching manifest sha256.
            manifest_rows = con.execute(
                """
                SELECT m.year_month, m.sha256, c.status, c.sha256
                FROM audit.source_manifest m
                LEFT JOIN audit.file_checkpoint c
                    ON c.source_file_id = CAST(
                        strftime(strptime(m.year_month || '-01', '%Y-%m-%d'), '%Y%m') AS INTEGER
                    )
                WHERE m.file_type = 'yellow_trip' AND m.year_month IS NOT NULL
                ORDER BY m.year_month ASC
                """
            ).fetchall()
            contiguous_end: datetime | None = None
            for ym, m_sha, cp_status, cp_sha in manifest_rows:
                if (
                    cp_status is not None
                    and str(cp_status) in ("COMPLETED", "STAGED")
                    and str(cp_sha) == str(m_sha)
                ):
                    contiguous_end = datetime.fromisoformat(month_end_timestamp(str(ym)))
                else:
                    break
            if contiguous_end is not None:
                new_lset = max(new_lset, contiguous_end)
                new_cet = max(new_cet, contiguous_end)
        now_ts = utc_now_naive()

        con.execute("BEGIN TRANSACTION;")
        try:
            if commit_all_staged:
                updated_rows = con.execute(
                    """
                    UPDATE audit.file_checkpoint
                    SET status = 'COMPLETED', batch_id = ?, updated_at = ?
                    WHERE status = 'STAGED'
                    RETURNING source_file_id
                    """,
                    [batch_id, now_ts],
                ).fetchall()
            else:
                updated_rows = con.execute(
                    """
                    UPDATE audit.file_checkpoint
                    SET status = 'COMPLETED', updated_at = ?
                    WHERE batch_id = ? AND status = 'STAGED'
                    RETURNING source_file_id
                    """,
                    [now_ts, batch_id],
                ).fetchall()
            completed_file_ids = sorted(int(r[0]) for r in updated_rows)

            con.execute(
                """
                UPDATE etl.metadata
                SET lset = ?, cet = ?
                WHERE source_name = ?
                """,
                [new_lset, new_cet, source_name],
            )
            con.execute(
                """
                UPDATE audit.etl_batch
                SET status = 'COMPLETED', finished_at = ?
                WHERE batch_id = ?
                """,
                [now_ts, batch_id],
            )
            log_etl_step(
                con,
                batch_id,
                "commit_watermark",
                "SUCCESS",
                row_count=len(completed_file_ids),
                started_at=started_at,
                finished_at=now_ts,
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
        "lset_committed": new_lset.isoformat(sep=" "),
        "cet": new_cet.isoformat(sep=" "),
        "completed_file_ids": completed_file_ids,
        "status": "COMPLETED",
    }


@custom
def commit_watermark_block(*args: Any, **kwargs: Any) -> dict[str, Any]:
    """Mage AI custom block entrypoint strictly downstream of log_dbt_test_results."""
    test_gate = find_upstream_dict(
        args,
        "all_passed",
        fallback=kwargs.get("test_gate"),
        label="commit_watermark_block",
    )
    if not test_gate.get("all_passed", False):
        raise RuntimeError(
            f"Refusing to commit watermark: test_gate.all_passed is {test_gate.get('all_passed')}"
        )
    return commit_watermark(
        str(test_gate["batch_id"]),
        source_name=str(kwargs.get("source_name", SOURCE_NAME)),
        commit_all_staged=bool(kwargs.get("commit_all_staged", False)),
        db_path=kwargs.get("db_path"),
        temp_dir=kwargs.get("temp_dir"),
        memory_limit=kwargs.get("memory_limit"),
    )
