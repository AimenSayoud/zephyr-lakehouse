-- Singular data-contract test: fail if any Gold daily temperature violates physical bounds
SELECT *
FROM {{ ref('fct_eu_climate_daily') }}
WHERE temp_max_c < temp_min_c
   OR temp_max_c > 55.0
   OR temp_min_c < -50.0
   OR pm2_5_mean_ugm3 < 0.0
