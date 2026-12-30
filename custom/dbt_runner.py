"""Shared dbt Core CLI runner reused by Mage custom blocks and script/run_pipeline_local.py."""

from __future__ import annotations

import os
import subprocess
import sys
from collections.abc import Sequence
from pathlib import Path

from custom.dw_config import REPO_ROOT, get_settings


def run_dbt_command(
    args: Sequence[str],
    *,
    db_path: Path | None = None,
    temp_dir: Path | None = None,
    memory_limit: str | None = None,
    target_path: Path | None = None,
    clear_run_results: bool = False,
    check: bool = True,
) -> subprocess.CompletedProcess[str]:
    """Run dbt Core targeting repo-root dbt_transformer/ with explicit DuckDB env vars.

    NOTE: Never pass ``--full-refresh`` against a multi-month ``dds.fact_taxi_trip``;
    ``stage.clean_trip`` holds only the latest batch (<= 2 months).
    """
    settings = get_settings(REPO_ROOT)
    resolved_db = (db_path or settings.duckdb_path).resolve()
    resolved_temp = (temp_dir or settings.temp_dir).resolve()
    resolved_mem = memory_limit or settings.memory_limit
    project_dir = REPO_ROOT / "dbt_transformer"
    resolved_target = (target_path or (project_dir / "target")).resolve()

    if clear_run_results:
        (resolved_target / "run_results.json").unlink(missing_ok=True)

    env = os.environ.copy()
    env["DUCKDB_PATH"] = str(resolved_db)
    env["DUCKDB_TEMP_DIR"] = str(resolved_temp)
    env["DUCKDB_MEMORY_LIMIT"] = resolved_mem

    cmd = [
        sys.executable,
        "-m",
        "dbt.cli.main",
        *args,
        "--project-dir",
        str(project_dir),
        "--profiles-dir",
        str(project_dir),
    ]
    if target_path is not None:
        cmd.extend(["--target-path", str(resolved_target)])

    print(f"[dbt] {' '.join(args)}", flush=True)
    proc = subprocess.run(
        cmd,
        cwd=str(REPO_ROOT),
        env=env,
        text=True,
        capture_output=True,
    )
    if proc.stdout:
        print(proc.stdout.rstrip(), flush=True)
    if proc.stderr:
        print(proc.stderr.rstrip(), file=sys.stderr, flush=True)
    if check and proc.returncode != 0:
        raise RuntimeError(f"dbt command failed (exit={proc.returncode}): {' '.join(args)}")
    return proc
