"""Local Windows (uv) runner executing the full NYC Yellow Taxi BI ETL DAG deterministically."""

from __future__ import annotations

import argparse
import sys
import time
from collections.abc import Sequence
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from custom.commit_watermark import commit_watermark  # noqa: E402
from custom.dbt_runner import run_dbt_command  # noqa: E402
from custom.dw_config import (  # noqa: E402
    MAX_TRIP_FILES_PER_BATCH,
    connect_duckdb,
    get_settings,
    mark_batch_failed,
    year_month_to_file_id,
)
from custom.init_duckdb import init_duckdb  # noqa: E402
from custom.log_dbt_test_results import log_dbt_test_results  # noqa: E402
from data_exporters.duckdbloader import stage_batch_to_duckdb  # noqa: E402
from data_loaders.get_lset_cet import select_batch  # noqa: E402
from data_loaders.load_manifest import sync_manifest  # noqa: E402
from data_loaders.load_reference_data import load_reference_tables  # noqa: E402
from data_loaders.load_yellow_trips import build_staging_plan  # noqa: E402
from transformers.clean_stage import clean_stage  # noqa: E402


def _run_dbt(
    args: Sequence[str],
    *,
    db_path: Path,
    temp_dir: Path,
    memory_limit: str,
    clear_run_results: bool = False,
    check: bool = True,
):
    return run_dbt_command(
        args,
        db_path=db_path,
        temp_dir=temp_dir,
        memory_limit=memory_limit,
        clear_run_results=clear_run_results,
        check=check,
    )


def _list_pending_months(db_path: Path, temp_dir: Path) -> list[str]:
    con = connect_duckdb(db_path, temp_dir=temp_dir, read_only=True)
    try:
        rows = con.execute(
            """
            SELECT m.year_month
            FROM audit.source_manifest m
            LEFT JOIN audit.file_checkpoint c
                ON c.source_file_id = CAST(
                    strftime(strptime(m.year_month || '-01', '%Y-%m-%d'), '%Y%m') AS INTEGER
                )
            WHERE m.file_type = 'yellow_trip'
              AND m.year_month IS NOT NULL
              AND (
                  c.source_file_id IS NULL
                  OR c.status != 'COMPLETED'
                  OR c.sha256 != m.sha256
              )
            ORDER BY m.year_month ASC
            """
        ).fetchall()
    finally:
        con.close()
    return [str(r[0]) for r in rows]


def _chunk(items: Sequence[str], size: int) -> list[list[str]]:
    return [list(items[idx : idx + size]) for idx in range(0, len(items), size)]


def run_pipeline(
    *,
    reset_db: bool = False,
    max_batches: int | None = None,
    only_year_months: Sequence[str] | None = None,
    batch_size: int = MAX_TRIP_FILES_PER_BATCH,
    olap_on_final_batch: bool = True,
    db_path: Path | None = None,
    temp_dir: Path | None = None,
    memory_limit: str | None = None,
    landing_dir: Path | None = None,
) -> dict[str, object]:
    """Execute full DAG: init -> manifest -> ref -> staged batches -> dbt -> test -> commit.

    WARNING: Never run ``dbt run --full-refresh`` after a multi-month backfill;
    ``stage.clean_trip`` holds only the latest batch (<= 2 months).
    """
    if batch_size < 1:
        raise ValueError(f"batch_size must be >= 1, got {batch_size}")
    if max_batches is not None and max_batches < 1:
        raise ValueError(f"max_batches must be >= 1, got {max_batches}")
    if only_year_months is not None:
        for ym in only_year_months:
            year_month_to_file_id(ym)

    t0 = time.perf_counter()
    settings = get_settings(REPO_ROOT)
    resolved_db = db_path or settings.duckdb_path
    resolved_temp = temp_dir or settings.temp_dir
    resolved_mem = memory_limit or settings.memory_limit
    resolved_landing = landing_dir or settings.landing_dir

    if reset_db and resolved_db.exists():
        resolved_db.unlink()
        wal = resolved_db.with_suffix(resolved_db.suffix + ".wal")
        if wal.exists():
            wal.unlink()
        print(f"[runner] Deleted existing DB for clean init: {resolved_db}", flush=True)

    init_res = init_duckdb(resolved_db, temp_dir=resolved_temp, memory_limit=resolved_mem)
    print(f"[runner] init_duckdb: {init_res['schemas']} | lset={init_res['lset']}", flush=True)

    man_res = sync_manifest(
        resolved_landing / "source_manifest.json",
        db_path=resolved_db,
        temp_dir=resolved_temp,
        memory_limit=resolved_mem,
    )
    print(f"[runner] load_manifest: {man_res}", flush=True)

    pending_set = set(_list_pending_months(resolved_db, resolved_temp))
    if only_year_months is not None:
        target_months = [ym for ym in only_year_months if ym in pending_set]
    else:
        target_months = sorted(pending_set)

    if not target_months:
        print("[runner] No pending/changed months to process (NO_OP).", flush=True)
        return {"status": "NO_OP", "batches_run": 0}

    month_batches = _chunk(target_months, batch_size)
    if max_batches is not None:
        month_batches = month_batches[:max_batches]

    # Load reference tables once before batch loop.
    ref_res = load_reference_tables(
        landing_dir=resolved_landing,
        db_path=resolved_db,
        temp_dir=resolved_temp,
        memory_limit=resolved_mem,
    )
    print(f"[runner] load_reference_data: {ref_res}", flush=True)

    dbt_env_kwargs = {
        "db_path": resolved_db,
        "temp_dir": resolved_temp,
        "memory_limit": resolved_mem,
    }

    seeded_once = False
    batches_completed: list[dict[str, object]] = []
    total_batches = len(month_batches)

    for idx, ym_group in enumerate(month_batches, start=1):
        is_final = idx == total_batches
        b_t0 = time.perf_counter()
        print(
            f"\n[runner] === Batch {idx}/{total_batches}: {ym_group} ===",
            flush=True,
        )
        batch = select_batch(
            db_path=resolved_db,
            temp_dir=resolved_temp,
            memory_limit=resolved_mem,
            max_files=len(ym_group),
            only_year_months=ym_group,
        )
        if batch["no_op"]:
            print(f"[runner] Batch {ym_group} already COMPLETED with matching sha256.", flush=True)
            continue

        plan = build_staging_plan(
            batch,
            landing_dir=resolved_landing,
            db_path=resolved_db,
            temp_dir=resolved_temp,
            memory_limit=resolved_mem,
        )
        plan = clean_stage(plan)
        stage_res = stage_batch_to_duckdb(
            plan,
            db_path=resolved_db,
            temp_dir=resolved_temp,
            memory_limit=resolved_mem,
        )
        print(
            f"[runner] staged batch={stage_res['batch_id']} "
            f"raw={stage_res['raw_rows_loaded']} dup={stage_res['dq01_duplicates_logged']} "
            f"clean={stage_res['clean_trip_rows']}",
            flush=True,
        )

        if not seeded_once:
            _run_dbt(["seed"], **dbt_env_kwargs)
            _run_dbt(["snapshot"], **dbt_env_kwargs)
            _run_dbt(["run", "--select", "path:model/dds", "--exclude", "fact_taxi_trip"],
                     **dbt_env_kwargs)
            seeded_once = True

        _run_dbt(["run", "--select", "fact_taxi_trip"], **dbt_env_kwargs)

        run_full_olap_and_commit = (not olap_on_final_batch) or is_final
        if run_full_olap_and_commit:
            _run_dbt(["run", "--select", "path:model/olap"], **dbt_env_kwargs)
            rr_path = REPO_ROOT / "dbt_transformer" / "target" / "run_results.json"
            test_proc = _run_dbt(["test"], clear_run_results=True, check=False, **dbt_env_kwargs)
            if not rr_path.exists():
                con = connect_duckdb(resolved_db, temp_dir=resolved_temp, memory_limit=resolved_mem)
                try:
                    mark_batch_failed(con, batch["batch_id"])
                finally:
                    con.close()
                raise RuntimeError(
                    f"dbt test exited with {test_proc.returncode} without writing fresh "
                    f"{rr_path}; watermark commit blocked."
                )
            gate = log_dbt_test_results(
                batch["batch_id"],
                run_results_path=rr_path,
                db_path=resolved_db,
                temp_dir=resolved_temp,
                memory_limit=resolved_mem,
                fail_on_error=True,
            )
            if test_proc.returncode != 0:
                raise RuntimeError(f"dbt test exited with {test_proc.returncode}")
            commit_res = commit_watermark(
                batch["batch_id"],
                commit_all_staged=olap_on_final_batch,
                db_path=resolved_db,
                temp_dir=resolved_temp,
                memory_limit=resolved_mem,
            )
            print(
                f"[runner] COMMITTED lset={commit_res['lset_committed']} "
                f"tests={gate['passed_tests']}/{gate['total_tests']} "
                f"files={len(commit_res['completed_file_ids'])}",
                flush=True,
            )
            batches_completed.append(
                {"batch": batch["batch_id"], "gate": gate, "commit": commit_res}
            )
        else:
            print(
                f"[runner] Deferred OLAP & watermark commit for batch {batch['batch_id']} "
                f"(status stays STAGED until final batch passes full dbt test).",
                flush=True,
            )
            batches_completed.append({"batch": batch["batch_id"], "status": "STAGED"})

        print(f"[runner] Batch {idx}/{total_batches} elapsed: {time.perf_counter() - b_t0:.2f}s",
              flush=True)

    elapsed = time.perf_counter() - t0
    size_mb = resolved_db.stat().st_size / (1024 * 1024) if resolved_db.exists() else 0.0
    print(f"\n[runner] DONE in {elapsed:.2f}s | DB size={size_mb:.2f} MB", flush=True)
    return {
        "status": "COMPLETED",
        "batches_run": len(batches_completed),
        "elapsed_sec": round(elapsed, 2),
        "db_size_mb": round(size_mb, 2),
        "batches": batches_completed,
    }


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run NYC Yellow Taxi BI ETL DAG locally via uv.")
    parser.add_argument("--reset-db", action="store_true", help="Delete existing DB before init.")
    parser.add_argument("--max-batches", type=int, default=None, help="Limit number of batches.")
    parser.add_argument(
        "--only-year-months",
        nargs="+",
        default=None,
        help="Explicit YYYY-MM list to process.",
    )
    parser.add_argument("--batch-size", type=int, default=MAX_TRIP_FILES_PER_BATCH)
    parser.add_argument(
        "--olap-every-batch",
        action="store_true",
        help="Rebuild OLAP cube/marts, run full dbt test, and commit after every batch.",
    )
    return parser.parse_args(argv)


def main() -> None:
    args = parse_args()
    run_pipeline(
        reset_db=args.reset_db,
        max_batches=args.max_batches,
        only_year_months=args.only_year_months,
        batch_size=args.batch_size,
        olap_on_final_batch=not args.olap_every_batch,
    )


if __name__ == "__main__":
    main()
