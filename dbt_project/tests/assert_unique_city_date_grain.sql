-- Singular data-contract test: fail if any (city_id, date_key) appears more than once in Gold fact
SELECT city_id, date_key, COUNT(*) AS row_cnt
FROM {{ ref('fct_eu_climate_daily') }}
GROUP BY city_id, date_key
HAVING COUNT(*) > 1
