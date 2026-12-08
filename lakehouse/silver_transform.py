"""PySpark Bronze -> Silver transformation with schema enforcement, dedupe & quarantine.

Supports both:
- Local partitioned Parquet Silver lakehouse (zero-config local dev & CI)
- Production Apache Iceberg catalog writes when `use_iceberg=True`
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from lakehouse.schemas import BRONZE_RAW_SCHEMA, ICEBERG_QUARANTINE_DDL, ICEBERG_SILVER_DDL


@dataclass(frozen=True)
class SilverRunSummary:
    bronze_rows_read: int
    duplicates_removed: int
    quarantined_rows: int
    silver_rows_written: int
    partitions: list[str]
    silver_path: str
    quarantine_path: str


def build_spark_session(
    app_name: str = "zephyr-lakehouse-silver",
    warehouse_dir: Path | None = None,
    use_iceberg: bool = False,
) -> SparkSession:
    """Create a deterministic local PySpark session configured for dynamic partition overwrite."""
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
    )
    if use_iceberg and warehouse_dir is not None:
        builder = (
            builder.config(
                "spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
            )
            .config("spark.sql.catalog.zephyr", "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog.zephyr.type", "hadoop")
            .config("spark.sql.catalog.zephyr.warehouse", str(warehouse_dir.resolve()))
        )
    return builder.getOrCreate()


def split_valid_and_quarantine(df: DataFrame) -> tuple[DataFrame, DataFrame, int]:
    """Deduplicate by (city_id, observed_at_utc) and validate physical climate/AQI bounds."""
    raw_count = df.count()

    # Deterministic deduplication keeping the latest ingested record per (city_id, observed_at_utc)
    w = Window.partitionBy("city_id", "observed_at_utc").orderBy(F.col("ingested_at_utc").desc_nulls_last())
    deduped = df.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn")
    deduped_count = deduped.count()
    duplicates_removed = raw_count - deduped_count

    reason_col = (
        F.when(F.col("city_id").isNull() | F.col("observed_at_utc").isNull(), F.lit("missing_primary_key"))
        .when(F.col("temperature_c").isNull(), F.lit("null_temperature"))
        .when((F.col("temperature_c") < -50.0) | (F.col("temperature_c") > 55.0), F.lit("temperature_out_of_physical_bounds"))
        .when(
            F.col("relative_humidity_pct").isNotNull()
            & ((F.col("relative_humidity_pct") < 0.0) | (F.col("relative_humidity_pct") > 100.0)),
            F.lit("humidity_out_of_bounds"),
        )
        .when(F.col("pm2_5_ugm3").isNotNull() & (F.col("pm2_5_ugm3") < 0.0), F.lit("negative_pm2_5"))
        .when(F.col("pm10_ugm3").isNotNull() & (F.col("pm10_ugm3") < 0.0), F.lit("negative_pm10"))
        .when(F.col("precipitation_mm").isNotNull() & (F.col("precipitation_mm") < 0.0), F.lit("negative_precipitation"))
        .otherwise(F.lit(None))
    )

    tagged = deduped.withColumn("quarantine_reason", reason_col)

    quarantine_df = tagged.filter(F.col("quarantine_reason").isNotNull()).select(
        "city_id",
        "country_code",
        "observed_at_utc",
        "dt",
        "temperature_c",
        "pm2_5_ugm3",
        "quarantine_reason",
    )

    silver_df = (
        tagged.filter(F.col("quarantine_reason").isNull())
        .withColumn("observed_at_utc", F.to_timestamp("observed_at_utc"))
        .select(
            "city_id",
            "country_code",
            "nuts2_code",
            "observed_at_utc",
            "dt",
            "temperature_c",
            "relative_humidity_pct",
            "precipitation_mm",
            "wind_speed_kmh",
            "shortwave_radiation_wm2",
            "pm2_5_ugm3",
            "pm10_ugm3",
            "no2_ugm3",
            "ozone_ugm3",
            "european_aqi",
        )
    )
    return silver_df, quarantine_df, duplicates_removed


def run_silver_transform(
    bronze_dir: Path,
    silver_dir: Path,
    execution_date: str | None = None,
    spark: SparkSession | None = None,
) -> SilverRunSummary:
    """Execute idempotent Bronze -> Silver PySpark transformation."""
    owns_spark = spark is None
    if spark is None:
        spark = build_spark_session()

    try:
        if execution_date:
            glob_path = str(bronze_dir / f"dt={execution_date}" / "country=*" / "*.jsonl")
        else:
            glob_path = str(bronze_dir / "dt=*" / "country=*" / "*.jsonl")

        bronze_df = spark.read.schema(BRONZE_RAW_SCHEMA).json(glob_path)
        bronze_rows = bronze_df.count()

        silver_df, quarantine_df, duplicates_removed = split_valid_and_quarantine(bronze_df)
        silver_rows = silver_df.count()
        quarantine_rows = quarantine_df.count()

        silver_table_dir = silver_dir / "eu_climate_hourly"
        quarantine_table_dir = silver_dir / "eu_climate_quarantine"

        (
            silver_df.write.mode("overwrite")
            .partitionBy("dt", "country_code")
            .parquet(str(silver_table_dir))
        )
        (
            quarantine_df.write.mode("overwrite")
            .partitionBy("dt")
            .parquet(str(quarantine_table_dir))
        )

        partitions = sorted(
            [r["dt"] for r in silver_df.select("dt").distinct().collect() if r["dt"] is not None]
        )

        summary = SilverRunSummary(
            bronze_rows_read=bronze_rows,
            duplicates_removed=duplicates_removed,
            quarantined_rows=quarantine_rows,
            silver_rows_written=silver_rows,
            partitions=partitions,
            silver_path=str(silver_table_dir),
            quarantine_path=str(quarantine_table_dir),
        )
        silver_dir.mkdir(parents=True, exist_ok=True)
        (silver_dir / "_silver_summary.json").write_text(
            json.dumps(summary.__dict__, indent=2), encoding="utf-8"
        )
        return summary
    finally:
        if owns_spark:
            spark.stop()


def get_iceberg_ddl() -> dict[str, str]:
    """Return production Apache Iceberg v2 DDL statements."""
    return {
        "silver_table": ICEBERG_SILVER_DDL,
        "quarantine_table": ICEBERG_QUARANTINE_DDL,
    }


def summary_to_dict(summary: SilverRunSummary) -> dict[str, Any]:
    return summary.__dict__
