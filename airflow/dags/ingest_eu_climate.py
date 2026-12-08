"""Daily parameterized Apache Airflow TaskFlow DAG for zephyr-lakehouse.

Pipeline: fetch_bronze -> spark_silver_transform -> dbt_build_and_test -> publish_quality_summary.
Idempotent on logical execution date (`ds`) — never relies on wall-clock `datetime.now()`.
"""

from __future__ import annotations

import subprocess
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

try:
    from airflow.decorators import dag, task
except ImportError:  # Lightweight fallback so static unit tests run without heavy Airflow install
    def dag(**_kwargs: Any):  # type: ignore[misc]
        def _wrap(fn: Any) -> Any:
            fn._dag_meta = _kwargs
            return fn
        return _wrap

    def task(**_kwargs: Any):  # type: ignore[misc]
        def _wrap(fn: Any) -> Any:
            def _stub(*_args: Any, **_kw: Any) -> dict[str, Any]:
                return {"task": fn.__name__, "silver_rows": 0}
            _stub._task_meta = _kwargs  # type: ignore[attr-defined]
            return _stub
        return _wrap


DEFAULT_ARGS = {
    "owner": "zephyr-data-platform",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "sla": timedelta(minutes=30),
}

DAG_TASKS = (
    "fetch_bronze",
    "spark_silver_transform",
    "dbt_build_and_test",
    "publish_quality_summary",
)


@dag(
    dag_id="zephyr_ingest_eu_climate_daily",
    description="Daily idempotent EU climate & air-quality medallion pipeline (Bronze -> Silver -> Gold).",
    schedule="0 3 * * *",
    start_date=datetime(2025, 7, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["lakehouse", "pyspark", "iceberg", "dbt", "eu-climate"],
)
def zephyr_ingest_eu_climate_daily() -> None:
    @task()
    def fetch_bronze(ds: str = "2025-07-01") -> dict[str, Any]:
        from lakehouse.bronze_ingest import ingest_bronze_range

        return ingest_bronze_range(
            start_date=ds,
            end_date=ds,
            bronze_dir=Path("/opt/zephyr/data/bronze"),
        )

    @task()
    def spark_silver_transform(bronze_meta: dict[str, Any], ds: str = "2025-07-01") -> dict[str, Any]:
        from lakehouse.silver_transform import run_silver_transform

        summary = run_silver_transform(
            bronze_dir=Path("/opt/zephyr/data/bronze"),
            silver_dir=Path("/opt/zephyr/data/silver"),
            execution_date=ds,
        )
        return {**summary.__dict__, "bronze_source": bronze_meta.get("source")}

    @task()
    def dbt_build_and_test(silver_meta: dict[str, Any]) -> dict[str, Any]:
        subprocess.run(
            ["dbt", "build", "--profiles-dir", ".", "--project-dir", "."],
            cwd="/opt/zephyr/dbt_project",
            check=True,
        )
        return {"dbt_status": "passed", "silver_rows": silver_meta["silver_rows_written"]}

    @task()
    def publish_quality_summary(gold_meta: dict[str, Any], ds: str = "2025-07-01") -> str:
        return f"zephyr_lakehouse[{ds}] OK: {gold_meta['silver_rows']} Silver rows verified through dbt Gold"

    bronze = fetch_bronze()
    silver = spark_silver_transform(bronze)
    gold = dbt_build_and_test(silver)
    publish_quality_summary(gold)


dag_instance = zephyr_ingest_eu_climate_daily()
