WITH daily AS (
    SELECT * FROM {{ ref('int_city_daily_metrics') }}
),
regions AS (
    SELECT * FROM {{ ref('dim_region') }}
)
SELECT
    d.city_id || '_' || CAST(d.obs_date AS VARCHAR) AS climate_daily_sk,
    d.city_id,
    r.city_name,
    r.country_code,
    r.country_name,
    r.nuts2_code,
    d.obs_date AS date_key,
    d.hourly_obs_count,
    d.temp_mean_c,
    d.temp_max_c,
    d.temp_min_c,
    d.humidity_mean_pct,
    d.precipitation_sum_mm,
    d.wind_max_kmh,
    d.solar_mean_wm2,
    d.pm2_5_mean_ugm3,
    d.pm2_5_max_ugm3,
    d.pm10_mean_ugm3,
    d.no2_mean_ugm3,
    d.european_aqi_mean,
    d.european_aqi_max,
    CASE
        WHEN d.temp_max_c >= 32.0 THEN 'EXTREME_HEAT'
        WHEN d.temp_max_c >= 28.0 THEN 'HEAT_ADVISORY'
        ELSE 'NORMAL'
    END AS thermal_stress_band,
    CASE
        WHEN d.pm2_5_mean_ugm3 >= 25.0 OR d.european_aqi_max >= 60.0 THEN 'POOR_AQI'
        WHEN d.pm2_5_mean_ugm3 >= 15.0 OR d.european_aqi_max >= 40.0 THEN 'MODERATE_AQI'
        ELSE 'GOOD_AQI'
    END AS air_quality_band
FROM daily d
INNER JOIN regions r ON d.city_id = r.city_id
ORDER BY d.obs_date, d.city_id
