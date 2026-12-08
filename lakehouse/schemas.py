"""Explicit PySpark StructType schemas & Apache Iceberg DDL definitions.

Never relies on fragile JSON schema inference for Bronze -> Silver ingestion.
"""

from __future__ import annotations

from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

BRONZE_RAW_SCHEMA = StructType(
    [
        StructField("city_id", StringType(), nullable=False),
        StructField("country_code", StringType(), nullable=False),
        StructField("nuts2_code", StringType(), nullable=False),
        StructField("observed_at_utc", StringType(), nullable=False),
        StructField("dt", StringType(), nullable=False),
        StructField("temperature_c", DoubleType(), nullable=True),
        StructField("relative_humidity_pct", DoubleType(), nullable=True),
        StructField("precipitation_mm", DoubleType(), nullable=True),
        StructField("wind_speed_kmh", DoubleType(), nullable=True),
        StructField("shortwave_radiation_wm2", DoubleType(), nullable=True),
        StructField("pm2_5_ugm3", DoubleType(), nullable=True),
        StructField("pm10_ugm3", DoubleType(), nullable=True),
        StructField("no2_ugm3", DoubleType(), nullable=True),
        StructField("ozone_ugm3", DoubleType(), nullable=True),
        StructField("european_aqi", DoubleType(), nullable=True),
        StructField("ingested_at_utc", StringType(), nullable=True),
    ]
)

SILVER_CLEAN_SCHEMA = StructType(
    [
        StructField("city_id", StringType(), nullable=False),
        StructField("country_code", StringType(), nullable=False),
        StructField("nuts2_code", StringType(), nullable=False),
        StructField("observed_at_utc", TimestampType(), nullable=False),
        StructField("dt", StringType(), nullable=False),
        StructField("temperature_c", DoubleType(), nullable=False),
        StructField("relative_humidity_pct", DoubleType(), nullable=True),
        StructField("precipitation_mm", DoubleType(), nullable=True),
        StructField("wind_speed_kmh", DoubleType(), nullable=True),
        StructField("shortwave_radiation_wm2", DoubleType(), nullable=True),
        StructField("pm2_5_ugm3", DoubleType(), nullable=True),
        StructField("pm10_ugm3", DoubleType(), nullable=True),
        StructField("no2_ugm3", DoubleType(), nullable=True),
        StructField("ozone_ugm3", DoubleType(), nullable=True),
        StructField("european_aqi", DoubleType(), nullable=True),
    ]
)

# Production Apache Iceberg DDL executed when Iceberg Spark runtime is attached
ICEBERG_SILVER_DDL = """
CREATE TABLE IF NOT EXISTS zephyr.silver.eu_climate_hourly (
    city_id STRING NOT NULL,
    country_code STRING NOT NULL,
    nuts2_code STRING NOT NULL,
    observed_at_utc TIMESTAMP NOT NULL,
    dt STRING NOT NULL,
    temperature_c DOUBLE NOT NULL,
    relative_humidity_pct DOUBLE,
    precipitation_mm DOUBLE,
    wind_speed_kmh DOUBLE,
    shortwave_radiation_wm2 DOUBLE,
    pm2_5_ugm3 DOUBLE,
    pm10_ugm3 DOUBLE,
    no2_ugm3 DOUBLE,
    ozone_ugm3 DOUBLE,
    european_aqi DOUBLE
)
USING iceberg
PARTITIONED BY (dt, country_code)
TBLPROPERTIES (
    'format-version' = '2',
    'write.format.default' = 'parquet',
    'write.parquet.compression-codec' = 'zstd',
    'write.metadata.delete-after-commit.enabled' = 'true'
)
""".strip()

ICEBERG_QUARANTINE_DDL = """
CREATE TABLE IF NOT EXISTS zephyr.silver.eu_climate_quarantine (
    city_id STRING,
    country_code STRING,
    observed_at_utc STRING,
    dt STRING,
    temperature_c DOUBLE,
    pm2_5_ugm3 DOUBLE,
    quarantine_reason STRING NOT NULL
)
USING iceberg
PARTITIONED BY (dt)
TBLPROPERTIES ('format-version' = '2')
""".strip()
