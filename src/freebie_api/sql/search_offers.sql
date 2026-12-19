-- search_offers: nearby birthday offers with eligibility status and a recommendation score.
--
-- Runs unchanged on Databricks SQL and DuckDB: only functions both support, named
-- parameters (:name), and no dialect-specific date math -- the API pre-computes birthday
-- offsets as plain integers (see birthday.py).
--
-- Parameters
--   :lat, :lon                       user location
--   :lat_min/:lat_max/:lon_min/:lon_max   bounding box around the radius (cheap prefilter)
--   :radius_km                       exact distance cutoff
--   :categories                      comma list to filter on ('' = all)
--   :preferred_categories            comma list to boost in ranking ('' = none)
--   :memberships                     comma list of brand_ids the user has joined
--   :days_since_prev, :days_until_next   today relative to the last / next birthday
--   :prev_dom, :next_dom             day-of-month of those birthdays (Feb 29 -> 28 in non-leap years)
--   :prev_month_len, :next_month_len days in those birthday months
--   :age_prev, :age_next             age turned on those birthdays
--   :distance_scale_km               distance at which the score halves
--   :include_ineligible              also return missed / age-ineligible offers

WITH candidates AS (
  SELECT
    ol.*,
    -- Haversine great-circle distance in km (Earth radius 6371 km)
    2 * 6371.0 * ASIN(SQRT(
        POWER(SIN(RADIANS(ol.latitude - :lat) / 2), 2)
      + COS(RADIANS(:lat)) * COS(RADIANS(ol.latitude))
      * POWER(SIN(RADIANS(ol.longitude - :lon) / 2), 2)
    )) AS distance_km
  FROM ${gold}.offer_locations ol
  -- Bounding box first: plain range predicates on the clustered columns let the engine
  -- skip files before doing any trigonometry.
  WHERE ol.latitude  BETWEEN :lat_min AND :lat_max
    AND ol.longitude BETWEEN :lon_min AND :lon_max
    AND (:categories = '' OR INSTR(',' || :categories || ',', ',' || ol.category || ',') > 0)
),

in_radius AS (
  -- The box's corners are farther than the radius; trim to the true circle.
  SELECT * FROM candidates WHERE distance_km <= :radius_km
),

nearest_store AS (
  -- A brand's offer is redeemed once, at whichever store is closest.
  SELECT * FROM (
    SELECT
      *,
      ROW_NUMBER() OVER (PARTITION BY offer_id ORDER BY distance_km, location_id) AS store_rank,
      COUNT(*)     OVER (PARTITION BY offer_id)                                    AS stores_in_radius
    FROM in_radius
  ) ranked
  WHERE store_rank = 1
),

windows AS (
  -- Redemption window as day offsets around a birthday (0 = the birthday itself).
  --   day_of   -> [0, 0]      range -> [-days_before, days_after]
  --   month_of -> [1 - dom, month_len - dom]   (depends on WHICH birthday: Feb has 28 or 29 days)
  SELECT
    *,
    CASE WHEN window_type = 'month_of' THEN 1 - :prev_dom              ELSE -days_before END AS ws_prev,
    CASE WHEN window_type = 'month_of' THEN :prev_month_len - :prev_dom ELSE days_after  END AS we_prev,
    CASE WHEN window_type = 'month_of' THEN 1 - :next_dom              ELSE -days_before END AS ws_next,
    CASE WHEN window_type = 'month_of' THEN :next_month_len - :next_dom ELSE days_after  END AS we_next,
    (NOT requires_membership)
      OR INSTR(',' || :memberships || ',', ',' || brand_id || ',') > 0              AS is_member
  FROM nearest_store
),

timing AS (
  -- Which birthday does this offer refer to? The one that just passed if its window is
  -- still open (e.g. "up to 7 days after"), otherwise the next one.
  SELECT
    *,
    CASE WHEN use_prev THEN ws_prev - :days_since_prev ELSE ws_next + :days_until_next END AS opens_in_days,
    CASE WHEN use_prev THEN we_prev - :days_since_prev ELSE we_next + :days_until_next END AS closes_in_days,
    CASE WHEN use_prev THEN :age_prev ELSE :age_next END                                AS age_at_birthday,
    -- Membership must exist signup_lead_days before the (next) birthday.
    :days_until_next - signup_lead_days                                                 AS signup_deadline_in_days
  FROM (
    SELECT *, (:days_since_prev BETWEEN ws_prev AND we_prev) AS use_prev FROM windows
  ) w
),

eligibility AS (
  SELECT
    *,
    CASE
      WHEN (min_age IS NOT NULL AND age_at_birthday < min_age)
        OR (max_age IS NOT NULL AND age_at_birthday > max_age)       THEN 'age_ineligible'
      -- Window is open today
      WHEN opens_in_days <= 0 AND is_member                          THEN 'redeem_now'
      WHEN opens_in_days <= 0 AND (signup_lead_days = 0
            OR (NOT use_prev AND signup_deadline_in_days >= 0))      THEN 'join_and_redeem'
      WHEN opens_in_days <= 0                                        THEN 'missed_signup'
      -- Window opens later
      WHEN is_member                                                 THEN 'upcoming'
      WHEN signup_deadline_in_days >= 0                              THEN 'sign_up_by'
      ELSE                                                                'missed_signup'
    END AS status
  FROM timing
),

scored AS (
  SELECT
    *,
    ROUND(
        est_value_usd
      * CASE status
          WHEN 'redeem_now'      THEN 1.00
          WHEN 'join_and_redeem' THEN 0.90
          WHEN 'sign_up_by'      THEN 0.75
          WHEN 'upcoming'        THEN 0.60
          ELSE 0.0
        END
      * (1.0 / (1.0 + distance_km / :distance_scale_km))                -- nearer is better
      * CASE
          WHEN status IN ('redeem_now', 'join_and_redeem') AND closes_in_days <= 2 THEN 1.25  -- use it or lose it
          WHEN status = 'sign_up_by' AND signup_deadline_in_days <= 3              THEN 1.20  -- act soon
          ELSE 1.0
        END
      * CASE WHEN INSTR(',' || :preferred_categories || ',', ',' || category || ',') > 0
             THEN 1.20 ELSE 1.0 END                                    -- user's favorite categories
      * (0.5 + 0.5 * confidence)                                       -- trust in the data
    , 3) AS score
  FROM eligibility
)

SELECT
  offer_id, brand_id, brand_name, category, title, reward_type,
  CAST(est_value_usd AS DOUBLE)            AS est_value_usd,
  requires_membership, signup_lead_days, window_type, window_label, purchase_required,
  CAST(confidence AS DOUBLE)               AS confidence,
  location_id, address, city, state, postal_code, latitude, longitude,
  ROUND(distance_km, 2)                    AS distance_km,
  stores_in_radius,
  status, is_member, opens_in_days, closes_in_days, signup_deadline_in_days,
  CAST(score AS DOUBLE)                    AS score
FROM scored
WHERE :include_ineligible OR status NOT IN ('missed_signup', 'age_ineligible')
ORDER BY score DESC, distance_km, offer_id
