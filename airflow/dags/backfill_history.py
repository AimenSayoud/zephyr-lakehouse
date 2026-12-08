"""Parameterized idempotent historical backfill DAG for zephyr-lakehouse."""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

try:
    from airflow.decorators import dag, task
    from airflow.models.param import Param
except ImportError:
    def dag(**_kwargs: Any):  # type: ignore[misc]
        def _wrap(fn: Any) -> Any:
            fn._dag_meta = _kwargs
            return fn
        return _wrap

    def task(**_kwargs: Any):  # type: ignore[misc]
        def _wrap(fn: Any) -> Any:
            def _stub(*_args: Any, **_kw: Any) -> dict[str, Any]:
                return {"task": fn.__name__, "bronze_rows": 0}
            _stub._task_meta = _kwargs  # type: ignore[attr-defined]
            return _stub
        return _wrap

    def Param(default: Any, **_kwargs: Any) -> Any:  # type: ignore[misc]
        return default


@dag(
    dag_id="zephyr_backfill_eu_climate_range",
    description="Manual parameterized backfill overwriting Bronze & Silver partitions idempotently.",
    schedule=None,
    start_date=datetime(2025, 7, 1),
    catchup=False,
    default_args={"owner": "zephyr-data-platform", "retries": 1, "retry_delay": timedelta(minutes=3)},
    params={
        "start_date": Param("2025-07-01", type="string"),
        "end_date": Param("2025-07-14", type="string"),
    },
    tags=["lakehouse", "backfill", "idempotent"],
)
def zephyr_backfill_eu_climate_range() -> None:
    @task()
    def backfill_bronze(start_date: str = "2025-07-01", end_date: str = "2025-07-14") -> dict[str, Any]:
        from lakehouse.bronze_ingest import ingest_bronze_range

        return ingest_bronze_range(start_date, end_date, Path("/opt/zephyr/data/bronze"))

    @task()
    def rebuild_silver(bronze_meta: dict[str, Any]) -> dict[str, Any]:
        from lakehouse.silver_transform import run_silver_transform

        res = run_silver_transform(Path("/opt/zephyr/data/bronze"), Path("/opt/zephyr/data/silver"))
        return {**res.__dict__, "bronze_rows": bronze_meta["bronze_rows"]}

    rebuild_silver(backfill_bronze())


dag_instance = zephyr_backfill_eu_climate_range()
