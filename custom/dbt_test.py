"""Mage AI custom wrapper running ``dbt test`` after deleting stale run_results.json."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from custom.dbt_runner import run_dbt_command
from custom.dw_config import REPO_ROOT

if "custom" not in globals():
    try:
        from mage_ai.data_preparation.decorators import custom
    except ImportError:
        def custom(func: Any) -> Any:
            return func


@custom
def dbt_test(*args: Any, **kwargs: Any) -> dict[str, Any]:
    target_path = Path(kwargs["target_path"]) if kwargs.get("target_path") else (
        REPO_ROOT / "dbt_transformer" / "target"
    )
    proc = run_dbt_command(
        ["test"],
        db_path=kwargs.get("db_path"),
        temp_dir=kwargs.get("temp_dir"),
        memory_limit=kwargs.get("memory_limit"),
        target_path=target_path,
        clear_run_results=True,
        check=False,
    )
    rr_path = target_path / "run_results.json"
    return {
        "step": "dbt_test",
        "returncode": proc.returncode,
        "run_results_exists": rr_path.exists(),
    }
