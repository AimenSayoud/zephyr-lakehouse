-- Staging model reading PySpark Silver Parquet/Iceberg partitions via DuckDB
SELECT
    city_id,
    country_code,
    nuts2_code,
    CAST(observed_at_utc AS TIMESTAMP) AS observed_at_utc,
    CAST(dt AS DATE) AS obs_date,
    CAST(temperature_c AS DOUBLE) AS temperature_c,
    CAST(relative_humidity_pct AS DOUBLE) AS relative_humidity_pct,
    CAST(precipitation_mm AS DOUBLE) AS precipitation_mm,
    CAST(wind_speed_kmh AS DOUBLE) AS wind_speed_kmh,
    CAST(shortwave_radiation_wm2 AS DOUBLE) AS shortwave_radiation_wm2,
    CAST(pm2_5_ugm3 AS DOUBLE) AS pm2_5_ugm3,
    CAST(pm10_ugm3 AS DOUBLE) AS pm10_ugm3,
    CAST(no2_ugm3 AS DOUBLE) AS no2_ugm3,
    CAST(ozone_ugm3 AS DOUBLE) AS ozone_ugm3,
    CAST(european_aqi AS DOUBLE) AS european_aqi
FROM read_parquet('{{ env_var("ZEPHYR_SILVER_GLOB", "../data/silver/eu_climate_hourly/**/*.parquet") }}', hive_partitioning = true)
