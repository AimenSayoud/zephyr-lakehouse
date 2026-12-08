"""DAG integrity & architecture contract tests for zephyr-lakehouse."""

from __future__ import annotations

import importlib.util
from pathlib import Path

from lakehouse.regions import EU_REGIONS


def _load_module(path: Path, name: str):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_airflow_dags_import_cleanly() -> None:
    root = Path(__file__).resolve().parent.parent
    daily = _load_module(root / "airflow" / "dags" / "ingest_eu_climate.py", "ingest_eu_climate")
    backfill = _load_module(root / "airflow" / "dags" / "backfill_history.py", "backfill_history")

    assert daily.DAG_TASKS == (
        "fetch_bronze",
        "spark_silver_transform",
        "dbt_build_and_test",
        "publish_quality_summary",
    )
    assert callable(daily.zephyr_ingest_eu_climate_daily)
    assert callable(backfill.zephyr_backfill_eu_climate_range)


def test_eu_regions_reference_table_is_unique() -> None:
    assert len(EU_REGIONS) == 12
    assert len({r.city_id for r in EU_REGIONS}) == 12
    assert len({r.nuts2_code for r in EU_REGIONS}) == 12
