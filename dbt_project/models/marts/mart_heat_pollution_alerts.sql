-- Gold alert mart flagging European heatwave (temp_max >= 28C) or WHO PM2.5 / EU AQI advisories
SELECT
    climate_daily_sk,
    date_key,
    city_id,
    city_name,
    country_code,
    nuts2_code,
    temp_max_c,
    pm2_5_mean_ugm3,
    european_aqi_max,
    thermal_stress_band,
    air_quality_band,
    CASE
        WHEN thermal_stress_band = 'EXTREME_HEAT' AND air_quality_band != 'GOOD_AQI' THEN 'COMPOUND_HEAT_AQI'
        WHEN thermal_stress_band = 'EXTREME_HEAT' THEN 'EXTREME_HEAT_ALERT'
        WHEN air_quality_band = 'POOR_AQI' THEN 'POOR_AIR_QUALITY_ALERT'
        ELSE 'ADVISORY'
    END AS alert_severity
FROM {{ ref('fct_eu_climate_daily') }}
WHERE thermal_stress_band != 'NORMAL' OR air_quality_band != 'GOOD_AQI'
ORDER BY date_key DESC, temp_max_c DESC
