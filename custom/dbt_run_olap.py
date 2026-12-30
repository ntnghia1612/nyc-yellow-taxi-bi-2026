"""Mage AI custom wrapper running ``dbt run --select path:model/olap``."""

from __future__ import annotations

from typing import Any

from custom.dbt_runner import run_dbt_command

if "custom" not in globals():
    try:
        from mage_ai.data_preparation.decorators import custom
    except ImportError:
        def custom(func: Any) -> Any:
            return func


@custom
def dbt_run_olap(*args: Any, **kwargs: Any) -> dict[str, Any]:
    run_dbt_command(
        ["run", "--select", "path:model/olap"],
        db_path=kwargs.get("db_path"),
        temp_dir=kwargs.get("temp_dir"),
        memory_limit=kwargs.get("memory_limit"),
    )
    return {"step": "dbt_run_olap", "status": "SUCCESS"}
