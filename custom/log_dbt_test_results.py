"""Parse dbt run_results.json and persist test outcomes into audit.test_log."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from custom.dw_config import (
    REPO_ROOT,
    connect_duckdb,
    find_upstream_dict,
    log_etl_step,
    mark_batch_failed,
    safe_rollback,
    utc_now_naive,
)

if "custom" not in globals():
    try:
        from mage_ai.data_preparation.decorators import custom
    except ImportError:  # Option A: mage-ai runs in Docker, omitted from Windows uv env.
        def custom(func: Any) -> Any:
            return func

DEFAULT_TARGET_DIR = REPO_ROOT / "dbt_transformer" / "target"


def _extract_model_name(unique_id: str, manifest_nodes: dict[str, Any]) -> str:
    node = manifest_nodes.get(unique_id, {})
    attached = node.get("attached_node")
    if isinstance(attached, str) and attached:
        return attached.split(".")[-1]
    deps = node.get("depends_on", {}).get("nodes", [])
    if isinstance(deps, list) and deps:
        return ",".join(str(d).split(".")[-1] for d in deps[:3])
    return unique_id.split(".")[-1]


def log_dbt_test_results(
    batch_id: str,
    *,
    run_results_path: Path | str | None = None,
    manifest_path: Path | str | None = None,
    db_path: Path | str | None = None,
    temp_dir: Path | str | None = None,
    memory_limit: str | None = None,
    fail_on_error: bool = False,
    allow_warnings: bool = False,
) -> dict[str, Any]:
    """Load dbt test results into audit.test_log and return strict gate status (PASS-only).

    NOTE: MAX(test_log_id)+1 relies on DuckDB single-writer execution (threads: 1).
    """
    started_at = utc_now_naive()
    rr_path = (
        Path(run_results_path)
        if run_results_path is not None
        else (DEFAULT_TARGET_DIR / "run_results.json")
    )
    mf_path = (
        Path(manifest_path)
        if manifest_path is not None
        else (DEFAULT_TARGET_DIR / "manifest.json")
    )

    if not rr_path.exists():
        raise FileNotFoundError(f"dbt run_results.json not found: {rr_path}")

    rr_payload = json.loads(rr_path.read_text(encoding="utf-8"))
    manifest_nodes: dict[str, Any] = {}
    if mf_path.exists():
        mf_payload = json.loads(mf_path.read_text(encoding="utf-8"))
        manifest_nodes = dict(mf_payload.get("nodes", {}))

    results = rr_payload.get("results", [])
    test_rows: list[tuple[str, str, str, int, float]] = []
    passed = 0
    failed = 0
    warned = 0

    for item in results:
        unique_id = str(item.get("unique_id", ""))
        if not unique_id.startswith("test."):
            continue
        status_raw = str(item.get("status", "error")).upper()
        failures_val = item.get("failures")
        failures_int = int(failures_val) if failures_val is not None else 0
        exec_sec = float(item.get("execution_time") or 0.0)
        node_meta = manifest_nodes.get(unique_id, {})
        test_name = str(node_meta.get("name") or unique_id.split(".")[-1])
        model_name = _extract_model_name(unique_id, manifest_nodes)

        if status_raw == "PASS":
            passed += 1
        elif status_raw == "WARN":
            warned += 1
        else:
            failed += 1

        test_rows.append((test_name, model_name, status_raw, failures_int, exec_sec))

    total_tests = len(test_rows)
    # Strict 100% pass gate (matches GEMINI.md): WARN blocks commit unless allow_warnings=True.
    all_passed = total_tests > 0 and failed == 0 and (allow_warnings or warned == 0)
    run_at = utc_now_naive()

    con = connect_duckdb(db_path, temp_dir=temp_dir, memory_limit=memory_limit)
    try:
        con.execute("BEGIN TRANSACTION;")
        try:
            next_id = int(
                con.execute(
                    "SELECT COALESCE(MAX(test_log_id), 0) + 1 FROM audit.test_log"
                ).fetchone()[0]
            )
            inserts = [
                (next_id + idx, batch_id, t_name, m_name, status, fails, exec_s, run_at)
                for idx, (t_name, m_name, status, fails, exec_s) in enumerate(test_rows)
            ]
            if inserts:
                con.executemany(
                    """
                    INSERT INTO audit.test_log (
                        test_log_id,
                        batch_id,
                        test_name,
                        model_name,
                        status,
                        failures,
                        execution_time_sec,
                        run_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    inserts,
                )
            step_status = "SUCCESS" if all_passed else "FAILED"
            err_msg = (
                None
                if all_passed
                else f"{failed} failed, {warned} warned / {total_tests} total dbt tests"
            )
            log_etl_step(
                con,
                batch_id,
                "log_dbt_test_results",
                step_status,
                row_count=total_tests,
                error_message=err_msg,
                started_at=started_at,
                finished_at=run_at,
            )
            if not all_passed:
                # Keep file_checkpoint at 'STAGED' and never touch etl.metadata.lset.
                mark_batch_failed(con, batch_id, finished_at=run_at)
            con.execute("COMMIT;")
        except Exception:
            safe_rollback(con)
            raise
    finally:
        con.close()

    summary = {
        "batch_id": batch_id,
        "total_tests": total_tests,
        "passed_tests": passed,
        "warned_tests": warned,
        "failed_tests": failed,
        "all_passed": all_passed,
    }
    if fail_on_error and not all_passed:
        raise RuntimeError(
            f"dbt test gate failed for batch {batch_id}: "
            f"{failed} failed, {warned} warned out of {total_tests} tests (see audit.test_log)."
        )
    return summary


@custom
def log_dbt_tests(*args: Any, **kwargs: Any) -> dict[str, Any]:
    """Mage AI custom block entrypoint recording dbt test results before watermark commit."""
    upstream = find_upstream_dict(
        args,
        "batch_id",
        fallback=kwargs.get("batch_context"),
        label="log_dbt_tests",
    )
    return log_dbt_test_results(
        str(upstream["batch_id"]),
        run_results_path=kwargs.get("run_results_path"),
        manifest_path=kwargs.get("manifest_path"),
        db_path=kwargs.get("db_path"),
        temp_dir=kwargs.get("temp_dir"),
        memory_limit=kwargs.get("memory_limit"),
        fail_on_error=bool(kwargs.get("fail_on_error", True)),
        allow_warnings=bool(kwargs.get("allow_warnings", False)),
    )
