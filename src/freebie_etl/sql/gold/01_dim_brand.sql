-- dim_brand: one row per brand in the master list, with coverage stats.
-- LEFT JOINs on purpose: brands with no offer or no stores still appear (has_birthday_offer = false),
-- so gaps in coverage are visible instead of silently missing.
SELECT
  b.brand_id,
  b.brand_name,
  b.category,
  o.offer_id IS NOT NULL                AS has_birthday_offer,
  coalesce(l.location_count, 0)         AS location_count
FROM ${silver}.brands b
LEFT JOIN ${silver}.offers o
  ON o.brand_id = b.brand_id
LEFT JOIN (
  SELECT brand_id, count(*) AS location_count
  FROM ${silver}.locations
  GROUP BY brand_id
) l
  ON l.brand_id = b.brand_id
