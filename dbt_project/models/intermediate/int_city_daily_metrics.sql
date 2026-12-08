WITH hourly AS (
    SELECT * FROM {{ ref('stg_silver_observations') }}
)
SELECT
    city_id,
    country_code,
    nuts2_code,
    obs_date,
    COUNT(*) AS hourly_obs_count,
    ROUND(AVG(temperature_c), 2) AS temp_mean_c,
    ROUND(MAX(temperature_c), 2) AS temp_max_c,
    ROUND(MIN(temperature_c), 2) AS temp_min_c,
    ROUND(AVG(relative_humidity_pct), 1) AS humidity_mean_pct,
    ROUND(SUM(COALESCE(precipitation_mm, 0.0)), 2) AS precipitation_sum_mm,
    ROUND(MAX(wind_speed_kmh), 1) AS wind_max_kmh,
    ROUND(AVG(shortwave_radiation_wm2), 1) AS solar_mean_wm2,
    ROUND(AVG(pm2_5_ugm3), 2) AS pm2_5_mean_ugm3,
    ROUND(MAX(pm2_5_ugm3), 2) AS pm2_5_max_ugm3,
    ROUND(AVG(pm10_ugm3), 2) AS pm10_mean_ugm3,
    ROUND(AVG(no2_ugm3), 2) AS no2_mean_ugm3,
    ROUND(MAX(european_aqi), 1) AS european_aqi_max,
    ROUND(AVG(european_aqi), 1) AS european_aqi_mean
FROM hourly
GROUP BY city_id, country_code, nuts2_code, obs_date
