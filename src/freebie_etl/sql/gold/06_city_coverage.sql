-- city_coverage: how much birthday value can someone collect in each city?
-- You redeem each brand's offer once, no matter how many of its stores are nearby,
-- so value is summed over DISTINCT brands per city (first CTE), not over stores.
WITH city_brand AS (
  SELECT
    state,
    city,
    brand_id,
    max(est_value_usd)  AS value_usd,
    count(*)            AS stores
  FROM ${gold}.offer_locations
  GROUP BY state, city, brand_id
)
SELECT
  state,
  city,
  count(*)                                                       AS brands_with_offers,
  sum(stores)                                                    AS stores_with_offers,
  sum(value_usd)                                                 AS potential_value_usd,
  DENSE_RANK() OVER (PARTITION BY state ORDER BY sum(value_usd) DESC) AS rank_in_state
FROM city_brand
GROUP BY state, city
