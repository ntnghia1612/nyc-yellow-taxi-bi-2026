"""Build the incremental Parquet staging plan without loading trip rows into Pandas RAM."""

from __future__ import annotations

import hashlib
from pathlib import Path
from typing import Any

from custom.dw_config import (
    connect_duckdb,
    find_upstream_dict,
    get_settings,
    log_etl_step,
    mark_batch_failed,
    utc_now_naive,
)

if "data_loader" not in globals():
    try:
        from mage_ai.data_preparation.decorators import data_loader
    except ImportError:  # Option A: mage-ai runs in Docker, omitted from Windows uv env.
        def data_loader(func: Any) -> Any:
            return func


def _sha256_file(path: Path, chunk_size: int = 8 * 1024 * 1024) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        while chunk := fh.read(chunk_size):
            digest.update(chunk)
    return digest.hexdigest()


def build_staging_plan(
    batch_plan: dict[str, Any],
    *,
    landing_dir: Path | str | None = None,
    db_path: Path | str | None = None,
    temp_dir: Path | str | None = None,
    memory_limit: str | None = None,
    verify_sha256: bool = True,
) -> dict[str, Any]:
    """Validate selected Parquet files against checkpoint status and local SHA-256 digests."""
    started_at = utc_now_naive()
    settings = get_settings()
    resolved_landing = Path(landing_dir) if landing_dir is not None else settings.landing_dir
    batch_id = batch_plan.get("batch_id")
    selected_files = list(batch_plan.get("selected_files", []))

    files_to_stage: list[dict[str, Any]] = []
    skipped_files: list[dict[str, Any]] = []

    con = connect_duckdb(db_path, temp_dir=temp_dir, memory_limit=memory_limit)
    try:
        for item in selected_files:
            source_file_id = int(item["source_file_id"])
            file_name = str(item["file_name"])
            expected_sha = str(item["sha256"])

            cp_row = con.execute(
                """
                SELECT sha256, status
                FROM audit.file_checkpoint
                WHERE source_file_id = ?
                """,
                [source_file_id],
            ).fetchone()

            if (
                cp_row is not None
                and str(cp_row[1]) == "COMPLETED"
                and str(cp_row[0]) == expected_sha
            ):
                skipped_files.append({**item, "skip_reason": "COMPLETED_SHA_MATCH"})
                continue

            file_path = resolved_landing / file_name
            if not file_path.exists():
                raise FileNotFoundError(f"Expected landing Parquet missing: {file_path}")

            if verify_sha256:
                actual_sha = _sha256_file(file_path)
                if actual_sha != expected_sha:
                    raise ValueError(
                        f"SHA-256 mismatch for {file_name}: manifest={expected_sha}, "
                        f"disk={actual_sha}. Re-run download_tlc_data.py and load_manifest.py."
                    )

            files_to_stage.append(
                {
                    **item,
                    "file_path": str(file_path.resolve()),
                }
            )

        log_etl_step(
            con,
            batch_id,
            "load_yellow_trips",
            "SUCCESS",
            row_count=len(files_to_stage),
            started_at=started_at,
        )
    except Exception as exc:
        log_etl_step(
            con,
            batch_id,
            "load_yellow_trips",
            "FAILED",
            error_message=str(exc),
            started_at=started_at,
        )
        mark_batch_failed(con, batch_id)
        raise
    finally:
        con.close()

    return {
        **batch_plan,
        "files_to_stage": files_to_stage,
        "skipped_files": skipped_files,
        "no_op": len(files_to_stage) == 0,
    }


@data_loader
def load_yellow_trips(*args: Any, **kwargs: Any) -> dict[str, Any]:
    """Mage AI data_loader block entrypoint producing a zero-RAM Parquet staging plan."""
    batch_plan = find_upstream_dict(
        args,
        "selected_files",
        fallback=kwargs.get("batch_plan"),
        label="load_yellow_trips",
    )
    return build_staging_plan(
        batch_plan,
        landing_dir=kwargs.get("landing_dir"),
        db_path=kwargs.get("db_path"),
        temp_dir=kwargs.get("temp_dir"),
        memory_limit=kwargs.get("memory_limit"),
        verify_sha256=bool(kwargs.get("verify_sha256", True)),
    )
