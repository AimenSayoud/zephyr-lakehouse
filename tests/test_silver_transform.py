"""Hermetic PySpark unit tests for Bronze -> Silver dedupe, bounds quarantine & idempotency."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from lakehouse.silver_transform import (
    build_spark_session,
    get_iceberg_ddl,
    run_silver_transform,
)


@pytest.fixture(scope="module")
def spark():
    session = build_spark_session(app_name="zephyr-pytest")
    yield session
    session.stop()


def _write_jsonl(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as fh:
        for r in rows:
            fh.write(json.dumps(r) + "\n")


def test_deduplication_quarantine_and_idempotency(tmp_path: Path, spark) -> None:
    bronze = tmp_path / "bronze"
    silver = tmp_path / "silver"

    rows = [
        # Valid record
        {
            "city_id": "amsterdam-nl",
            "country_code": "NL",
            "nuts2_code": "NL32",
            "observed_at_utc": "2025-07-01T12:00:00Z",
            "dt": "2025-07-01",
            "temperature_c": 31.5,
            "relative_humidity_pct": 48.0,
            "precipitation_mm": 0.0,
            "wind_speed_kmh": 14.2,
            "shortwave_radiation_wm2": 720.0,
            "pm2_5_ugm3": 11.4,
            "pm10_ugm3": 19.2,
            "no2_ugm3": 15.1,
            "ozone_ugm3": 88.0,
            "european_aqi": 32.0,
            "ingested_at_utc": "2025-07-01T13:00:00Z",
        },
        # Exact duplicate with newer ingested_at_utc (must deduplicate cleanly)
        {
            "city_id": "amsterdam-nl",
            "country_code": "NL",
            "nuts2_code": "NL32",
            "observed_at_utc": "2025-07-01T12:00:00Z",
            "dt": "2025-07-01",
            "temperature_c": 31.8,
            "relative_humidity_pct": 47.0,
            "precipitation_mm": 0.0,
            "wind_speed_kmh": 14.2,
            "shortwave_radiation_wm2": 720.0,
            "pm2_5_ugm3": 11.4,
            "pm10_ugm3": 19.2,
            "no2_ugm3": 15.1,
            "ozone_ugm3": 88.0,
            "european_aqi": 32.0,
            "ingested_at_utc": "2025-07-01T14:00:00Z",
        },
        # Physically impossible temperature -> must route to quarantine
        {
            "city_id": "amsterdam-nl",
            "country_code": "NL",
            "nuts2_code": "NL32",
            "observed_at_utc": "2025-07-01T13:00:00Z",
            "dt": "2025-07-01",
            "temperature_c": 99.9,
            "relative_humidity_pct": 50.0,
            "precipitation_mm": 0.0,
            "wind_speed_kmh": 10.0,
            "shortwave_radiation_wm2": 600.0,
            "pm2_5_ugm3": 8.0,
            "pm10_ugm3": 12.0,
            "no2_ugm3": 10.0,
            "ozone_ugm3": 70.0,
            "european_aqi": 25.0,
            "ingested_at_utc": "2025-07-01T14:00:00Z",
        },
        # Negative PM2.5 sensor glitch -> must route to quarantine
        {
            "city_id": "amsterdam-nl",
            "country_code": "NL",
            "nuts2_code": "NL32",
            "observed_at_utc": "2025-07-01T14:00:00Z",
            "dt": "2025-07-01",
            "temperature_c": 29.0,
            "relative_humidity_pct": 52.0,
            "precipitation_mm": 0.0,
            "wind_speed_kmh": 11.0,
            "shortwave_radiation_wm2": 580.0,
            "pm2_5_ugm3": -4.2,
            "pm10_ugm3": 12.0,
            "no2_ugm3": 10.0,
            "ozone_ugm3": 70.0,
            "european_aqi": 25.0,
            "ingested_at_utc": "2025-07-01T14:00:00Z",
        },
    ]

    _write_jsonl(bronze / "dt=2025-07-01" / "country=NL" / "amsterdam-nl.jsonl", rows)

    first = run_silver_transform(bronze, silver, execution_date="2025-07-01", spark=spark)
    assert first.bronze_rows_read == 4
    assert first.duplicates_removed == 1
    assert first.quarantined_rows == 2
    assert first.silver_rows_written == 1
    assert first.partitions == ["2025-07-01"]

    # Re-running the same date partition must be strictly idempotent
    second = run_silver_transform(bronze, silver, execution_date="2025-07-01", spark=spark)
    assert second.silver_rows_written == 1
    silver_df = spark.read.parquet(str(silver / "eu_climate_hourly"))
    assert silver_df.count() == 1
    assert silver_df.collect()[0]["temperature_c"] == pytest.approx(31.8)

    q_df = spark.read.parquet(str(silver / "eu_climate_quarantine"))
    reasons = {r["quarantine_reason"] for r in q_df.collect()}
    assert reasons == {"temperature_out_of_physical_bounds", "negative_pm2_5"}


def test_iceberg_ddl_contains_format_v2() -> None:
    ddls = get_iceberg_ddl()
    assert "USING iceberg" in ddls["silver_table"]
    assert "'format-version' = '2'" in ddls["silver_table"]
    assert "eu_climate_quarantine" in ddls["quarantine_table"]
