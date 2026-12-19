-- offer_locations: the SERVING table behind the API's "offers near me" query.
-- Grain: one row per (offer, store). Deliberately denormalized: the API filters by a
-- lat/lon bounding box and computes distance, with zero joins at request time.
-- On Databricks the table is liquid-clustered by (latitude, longitude), so a bounding-box
-- filter only reads the files whose coordinate ranges overlap the box (data skipping).
SELECT
  o.offer_id,
  l.location_id,
  o.brand_id,
  o.brand_name,
  o.category,
  o.title,
  o.reward_type,
  o.est_value_usd,
  o.requires_membership,
  o.signup_lead_days,
  o.window_type,
  o.days_before,
  o.days_after,
  o.window_label,
  o.min_age,
  o.max_age,
  o.purchase_required,
  o.confidence,
  l.address,
  l.city,
  l.state,
  l.postal_code,
  l.latitude,
  l.longitude
FROM ${gold}.dim_offer o
JOIN ${gold}.dim_location l
  ON l.brand_id = o.brand_id
