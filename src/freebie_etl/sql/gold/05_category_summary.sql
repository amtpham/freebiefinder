-- category_summary: which categories offer the most birthday value?
-- Built from dim_offer (one row per offer), NOT offer_locations: averaging over
-- offer_locations would weight each offer by its store count -- a classic fan-out bug.
WITH per_offer AS (
  SELECT o.category, o.offer_id, o.brand_name, o.est_value_usd, b.location_count
  FROM ${gold}.dim_offer o
  JOIN ${gold}.dim_brand b
    ON b.brand_id = o.brand_id
)
SELECT
  category,
  count(*)                                         AS offers,
  sum(location_count)                              AS stores,
  round(avg(est_value_usd), 2)                     AS avg_value_usd,
  sum(est_value_usd)                               AS total_value_usd,
  max_by(brand_name, est_value_usd)                AS top_brand,
  max(est_value_usd)                               AS top_value_usd,
  RANK() OVER (ORDER BY sum(est_value_usd) DESC)   AS value_rank
FROM per_offer
GROUP BY category
