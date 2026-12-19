-- dim_location: one row per physical store (already validated + deduplicated in silver).
SELECT
  l.location_id,
  l.brand_id,
  b.brand_name,
  l.store_id,
  l.address,
  l.city,
  l.state,
  l.postal_code,
  l.latitude,
  l.longitude,
  l.coord_fix IS NOT NULL               AS coords_were_repaired
FROM ${silver}.locations l
JOIN ${gold}.dim_brand b
  ON b.brand_id = l.brand_id
