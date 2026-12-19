-- brands: every master brand, with what a user needs to know before joining its program.
SELECT
  b.brand_id,
  b.brand_name,
  b.category,
  b.has_birthday_offer,
  CAST(b.location_count AS INT) AS location_count,
  o.requires_membership,
  o.signup_lead_days
FROM ${gold}.dim_brand b
LEFT JOIN ${gold}.dim_offer o
  ON o.brand_id = b.brand_id
ORDER BY b.brand_name
