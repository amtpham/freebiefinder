-- dim_offer: one row per birthday offer, with a human-readable window label for the UI.
-- Note there is no true "fact" table in this domain (no transactions/events); offers are
-- descriptive entities. offer_locations (next) is the grain the app actually queries.
SELECT
  o.offer_id,
  o.brand_id,
  b.brand_name,
  o.title,
  o.category,
  o.reward_type,
  o.est_value_usd,
  o.requires_membership,
  o.signup_lead_days,
  o.window_type,
  o.days_before,
  o.days_after,
  CASE
    WHEN o.window_type = 'day_of'   THEN 'On your birthday'
    WHEN o.window_type = 'month_of' THEN 'Any day in your birthday month'
    WHEN o.days_before = 0          THEN concat('Birthday + ', o.days_after, ' days')
    WHEN o.days_before = o.days_after THEN concat(o.days_before, ' days before or after your birthday')
    ELSE concat(o.days_before, ' days before to ', o.days_after, ' days after')
  END                                   AS window_label,
  o.min_age,
  o.max_age,
  o.purchase_required,
  o.confidence,
  o.source_count,
  o.value_conflict
FROM ${silver}.offers o
JOIN ${gold}.dim_brand b
  ON b.brand_id = o.brand_id
