WITH dates AS (
    SELECT DISTINCT obs_date
    FROM {{ ref('int_city_daily_metrics') }}
)
SELECT
    obs_date AS date_key,
    EXTRACT(YEAR FROM obs_date) AS year_num,
    EXTRACT(MONTH FROM obs_date) AS month_num,
    EXTRACT(DAY FROM obs_date) AS day_num,
    EXTRACT(ISODOW FROM obs_date) AS iso_day_of_week,
    CASE WHEN EXTRACT(ISODOW FROM obs_date) IN (6, 7) THEN TRUE ELSE FALSE END AS is_weekend
FROM dates
ORDER BY date_key
