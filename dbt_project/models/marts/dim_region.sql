SELECT
    city_id,
    city_name,
    country_code,
    country_name,
    nuts2_code,
    CAST(latitude AS DOUBLE) AS latitude,
    CAST(longitude AS DOUBLE) AS longitude,
    CAST(population_k AS INTEGER) AS population_k
FROM {{ ref('eu_regions') }}
