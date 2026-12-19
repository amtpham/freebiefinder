"""
Silver: cleaned, conformed, deduplicated entities.

    bronze.ref_brands + ref_brand_aliases -> silver.brands, silver.brand_match_keys
    bronze.partner_promotions  ┐
    bronze.crowd_promotions    ┴-> parse -> DQ -> merge (1 offer per brand) -> silver.offers
    bronze.store_locations       -> parse -> repair -> DQ -> dedupe         -> silver.locations
    every rejected row                                                      -> silver.quarantine
    every DQ rule's pass/fail counts                                        -> silver.dq_results

Full refresh: silver is recomputed from bronze each run. Bronze is the source of truth
and the data is small, so this is simpler and always correct. At scale, the swap is
MERGE INTO with change detection (or Delta Change Data Feed) -- the transforms below
wouldn't change, only the sink.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from freebie_etl.config import Settings
from freebie_etl.normalize import (
    brand_key, normalize_category, normalize_state, parse_bool, parse_date_multi, parse_double,
    parse_int_or_zero, parse_max_age, parse_min_age, parse_money, parse_window, zip5,
)
from freebie_etl.quality import Rule, evaluate, split, summarize, to_quarantine

# Generous box around DC / Montgomery / Prince George's / Northern Virginia.
SERVICE_AREA = {"lat_min": 38.5, "lat_max": 39.5, "lon_min": -77.7, "lon_max": -76.6}

OFFER_RULES = [
    Rule("brand_matched", "brand_id IS NOT NULL"),
    Rule("window_parsed", "window_type IS NOT NULL"),
    Rule("value_parsed", "est_value_usd IS NOT NULL", "warn"),
    # NULL-safe on master_category: unknown brands are brand_matched's job, not this rule's.
    Rule("category_agrees_with_master",
         "source_category IS NULL OR master_category IS NULL OR source_category = master_category", "warn"),
    Rule("no_unexpected_fields", "unexpected_keys IS NULL OR size(unexpected_keys) = 0", "warn"),
]

_IN_AREA = (f"latitude BETWEEN {SERVICE_AREA['lat_min']} AND {SERVICE_AREA['lat_max']} "
            f"AND longitude BETWEEN {SERVICE_AREA['lon_min']} AND {SERVICE_AREA['lon_max']}")
LOCATION_RULES = [
    Rule("brand_matched", "brand_id IS NOT NULL"),
    Rule("has_coordinates", "latitude IS NOT NULL AND longitude IS NOT NULL"),
    # Geo rules are NULL-safe so a row with missing coords fails only has_coordinates:
    # one rule, one question.
    Rule("not_null_island", "latitude IS NULL OR NOT (abs(latitude) < 0.001 AND abs(longitude) < 0.001)"),
    Rule("in_service_area", f"latitude IS NULL OR ({_IN_AREA})"),
    Rule("state_recognized", "state IS NOT NULL", "warn"),
]

# Fields the crowdsourced JSON is known to carry. Anything else = schema drift worth a look.
CROWD_SCHEMA = (
    "id STRING, merchant STRING, deal_text STRING, tags ARRAY<STRING>, value_cents BIGINT, "
    "value_usd STRING, eligibility STRUCT<membership: STRING, join_days_before: INT, "
    "min_age: INT, max_age: INT>, window STRUCT<type: STRING, before: INT, after: INT>, "
    "purchase_required BOOLEAN, submitted_at STRING, upvotes INT"
)
CROWD_KNOWN_KEYS = ["id", "merchant", "deal_text", "tags", "value_cents", "value_usd", "eligibility",
                    "window", "purchase_required", "submitted_at", "upvotes"]


def _data_cols(df: DataFrame) -> list[str]:
    return [c for c in df.columns if not c.startswith("_")]


def _fingerprint(*cols: Column) -> Column:
    """Deterministic surrogate key: same inputs -> same id on every run (unlike
    monotonically_increasing_id), so downstream joins and API URLs stay stable."""
    return F.substring(F.sha2(F.concat_ws("|", *cols), 256), 1, 16)


# ---------------------------------------------------------------------------
# Brands
# ---------------------------------------------------------------------------
def clean_brands(ref_brands: DataFrame) -> DataFrame:
    return ref_brands.select(F.trim("brand_id").alias("brand_id"), F.trim("brand_name").alias("brand_name"),
                             F.trim("category").alias("category"))


def build_brand_match_keys(brands: DataFrame, ref_aliases: DataFrame) -> DataFrame:
    """match_key -> brand_id, from canonical names + curated aliases.

    Reference data problems are *configuration* errors, so they fail the job loudly
    (unlike row-level problems, which are quarantined). An alias that maps to two
    brands would silently mis-attribute offers -- never acceptable.
    """
    keys = (brands.select(brand_key(F.col("brand_name")).alias("match_key"), "brand_id")
            .unionByName(ref_aliases.select(brand_key(F.col("alias")).alias("match_key"),
                                            F.trim("brand_id").alias("brand_id")))
            .dropDuplicates())
    ambiguous = keys.groupBy("match_key").agg(F.collect_set("brand_id").alias("ids")).filter(F.size("ids") > 1)
    bad = ambiguous.limit(5).collect()
    if bad:
        raise ValueError(f"Ambiguous brand aliases (fix data/reference/brand_aliases.csv): {bad}")
    return keys


def _attach_brand(df: DataFrame, match_keys: DataFrame, brands: DataFrame) -> DataFrame:
    return (df.join(match_keys, "match_key", "left")
              .join(brands.select("brand_id", F.col("category").alias("master_category")), "brand_id", "left"))


# ---------------------------------------------------------------------------
# Offers: two sources -> one common shape ("offer candidates")
# ---------------------------------------------------------------------------
def clean_partner(bronze: DataFrame, match_keys: DataFrame, brands: DataFrame) -> tuple[DataFrame, int]:
    """Returns (candidates, exact_duplicates_removed)."""
    data = _data_cols(bronze)
    deduped = bronze.dropDuplicates(data)   # the feed re-sent identical rows
    removed = bronze.count() - deduped.count()

    w = parse_window(F.col("redemption_window"))
    parsed = deduped.select(
        F.lit("partner_feed").alias("source_system"),
        _fingerprint(*[F.coalesce(F.col(c), F.lit("")) for c in data]).alias("source_record_id"),
        F.trim("brand").alias("raw_brand"),
        brand_key(F.col("brand")).alias("match_key"),
        F.trim("offer_title").alias("title"),
        normalize_category(F.col("category")).alias("source_category"),
        F.regexp_replace(F.lower(F.trim("reward_type")), r"\s+", "_").alias("reward_type"),
        parse_money(F.col("est_value")).alias("est_value_usd"),
        parse_bool(F.col("membership_required")).alias("requires_membership"),
        parse_int_or_zero(F.col("signup_lead_days")).alias("signup_lead_days"),
        w["window_type"].alias("window_type"), w["days_before"].alias("days_before"),
        w["days_after"].alias("days_after"),
        parse_min_age(F.col("age_restriction")).alias("min_age"),
        parse_max_age(F.col("age_restriction")).alias("max_age"),
        F.coalesce(parse_bool(F.col("purchase_required")), F.lit(False)).alias("purchase_required"),
        parse_date_multi(F.col("last_updated")).cast("timestamp").alias("source_updated_at"),
        F.lit(None).cast("int").alias("upvotes"),
        F.lit(None).cast("array<string>").alias("unexpected_keys"),
        F.to_json(F.struct(*data)).alias("_raw_record"),
        "_source_file",
    )
    return _attach_brand(parsed, match_keys, brands), removed


def clean_crowd(bronze: DataFrame, match_keys: DataFrame, brands: DataFrame) -> DataFrame:
    j = F.from_json("raw_payload", CROWD_SCHEMA)
    staged = bronze.select(
        j.alias("j"), "raw_payload", "_source_file",
        # Schema-drift detector: keys present in the payload that our schema doesn't know.
        F.array_except(F.expr("json_object_keys(raw_payload)"),
                       F.array(*[F.lit(k) for k in CROWD_KNOWN_KEYS])).alias("unexpected_keys"),
    )
    wtype = F.col("j.window.type")
    deal = F.trim("j.deal_text")
    parsed = staged.select(
        F.lit("crowdsourced").alias("source_system"),
        F.col("j.id").alias("source_record_id"),
        F.trim("j.merchant").alias("raw_brand"),
        brand_key(F.col("j.merchant")).alias("match_key"),
        F.concat(F.upper(F.substring(deal, 1, 1)), F.substring(deal, 2, 10_000)).alias("title"),
        # try_element_at: out-of-range index -> NULL instead of an ANSI error (spam has tags=[])
        normalize_category(F.try_element_at("j.tags", F.lit(1))).alias("source_category"),
        F.try_element_at("j.tags", F.lit(2)).alias("reward_type"),
        # Schema drift: older records send value_cents (int), newer ones value_usd (string)
        F.coalesce((F.col("j.value_cents") / 100).cast("decimal(8,2)"),
                   parse_money(F.col("j.value_usd"))).alias("est_value_usd"),
        F.col("j.eligibility.membership").isNotNull().alias("requires_membership"),
        F.coalesce("j.eligibility.join_days_before", F.lit(0)).alias("signup_lead_days"),
        F.when(wtype == "day", "day_of").when(wtype == "month", "month_of")
         .when(wtype == "days_around", "range").alias("window_type"),
        F.when(wtype == "day", 0).when(wtype == "days_around", F.col("j.window.before")).alias("days_before"),
        F.when(wtype == "day", 0).when(wtype == "days_around", F.col("j.window.after")).alias("days_after"),
        F.col("j.eligibility.min_age").alias("min_age"),
        F.col("j.eligibility.max_age").alias("max_age"),
        F.coalesce("j.purchase_required", F.lit(False)).alias("purchase_required"),
        F.try_to_timestamp("j.submitted_at", F.lit("yyyy-MM-dd'T'HH:mm:ssXXX")).alias("source_updated_at"),
        F.col("j.upvotes").alias("upvotes"),
        "unexpected_keys",
        F.col("raw_payload").alias("_raw_record"),
        "_source_file",
    )
    return _attach_brand(parsed, match_keys, brands)


MERGE_OFFERS_SQL = """
-- One birthday offer per brand, merged across sources.
--   * Winner row: partner feed beats crowdsourced (curated > crowd); newest wins ties.
--   * Field-level survivorship: if the winner lacks a value, take the next source's.
--   * Provenance: which sources agreed, and whether they disagreed on value.
WITH ranked AS (
  SELECT
    *,
    ROW_NUMBER() OVER w_ordered                                   AS rn,
    FIRST_VALUE(est_value_usd, TRUE) OVER w_ordered_full          AS survived_value,
    -- Spark has no COUNT(DISTINCT ...) OVER; size(collect_set()) is the idiom.
    size(collect_set(source_system) OVER w_brand)                 AS source_count,
    array_sort(collect_set(source_system) OVER w_brand)           AS sources,
    MAX(est_value_usd) OVER w_brand - MIN(est_value_usd) OVER w_brand AS value_spread,
    MAX(upvotes) OVER w_brand                                     AS crowd_upvotes
  FROM {candidates}
  WINDOW
    w_brand        AS (PARTITION BY brand_id),
    w_ordered      AS (PARTITION BY brand_id ORDER BY source_priority, source_updated_at DESC),
    w_ordered_full AS (PARTITION BY brand_id ORDER BY source_priority, source_updated_at DESC
                       ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
)
SELECT
  substring(sha2(concat(brand_id, '|birthday'), 256), 1, 16) AS offer_id,
  brand_id,
  title,
  master_category                     AS category,
  reward_type,
  survived_value                      AS est_value_usd,
  requires_membership,
  signup_lead_days,
  window_type,
  days_before,
  days_after,
  min_age,
  max_age,
  purchase_required,
  sources,
  source_count,
  coalesce(value_spread > 0.01, FALSE) AS value_conflict,
  CAST(ROUND(CASE
    WHEN source_count > 1 AND coalesce(value_spread, 0) <= 0.01 THEN 1.0   -- independent sources agree
    WHEN source_count > 1                                       THEN 0.85  -- agree it exists, differ on value
    WHEN source_system = 'partner_feed'                         THEN 0.8   -- curated, single source
    ELSE 0.4 + LEAST(coalesce(crowd_upvotes, 0), 100) / 250.0              -- crowd-only: trust grows with votes
  END, 2) AS DECIMAL(3,2))            AS confidence,
  source_updated_at,
  current_timestamp()                 AS _processed_at
FROM ranked
WHERE rn = 1
"""


def merge_offers(spark: SparkSession, valid_candidates: DataFrame) -> DataFrame:
    view = "_silver_offer_candidates"
    (valid_candidates
        .withColumn("source_priority", F.when(F.col("source_system") == "partner_feed", 1).otherwise(2))
        .createOrReplaceTempView(view))
    return spark.sql(MERGE_OFFERS_SQL.format(candidates=view))


# ---------------------------------------------------------------------------
# Locations
# ---------------------------------------------------------------------------
def _in_range(c: Column, lo: float, hi: float) -> Column:
    return c.between(lo, hi)


def clean_locations(bronze: DataFrame, match_keys: DataFrame, brands: DataFrame) -> DataFrame:
    a = SERVICE_AREA
    lat_raw, lon_raw = parse_double(F.col("latitude")), parse_double(F.col("longitude"))
    # Repair: if "lat" looks like a DMV longitude and "lon" like a DMV latitude, they were
    # swapped. That's provable, so we fix it (and record that we did) instead of rejecting.
    swapped = (_in_range(lat_raw, a["lon_min"], a["lon_max"]) & _in_range(lon_raw, a["lat_min"], a["lat_max"]))
    swapped = F.coalesce(swapped, F.lit(False))
    data = _data_cols(bronze)
    parsed = bronze.select(
        F.trim("store_id").alias("store_id"),
        F.trim("brand_name").alias("raw_brand"),
        brand_key(F.col("brand_name")).alias("match_key"),
        F.regexp_replace(F.trim("address"), r"\s+", " ").alias("address"),
        F.initcap(F.trim("city")).alias("city"),
        normalize_state(F.col("state")).alias("state"),
        zip5(F.col("zip")).alias("postal_code"),
        F.when(swapped, lon_raw).otherwise(lat_raw).alias("latitude"),
        F.when(swapped, lat_raw).otherwise(lon_raw).alias("longitude"),
        F.when(swapped, F.lit("swapped_lat_lon")).alias("coord_fix"),
        # digits after the decimal point: used to keep the most precise duplicate
        F.length(F.regexp_extract(F.trim("latitude"), r"\.(\d+)$", 1)).alias("_coord_precision"),
        F.to_json(F.struct(*data)).alias("_raw_record"),
        "_source_file",
    )
    return _attach_brand(parsed, match_keys, brands)


def dedupe_locations(valid: DataFrame) -> DataFrame:
    """Near-duplicates: the same physical store listed twice (different casing, rounded
    coordinates). Identity = brand + normalized address + ZIP. Keep the most precise row.
    (store_id would be too easy -- in real feeds, re-listings often get new IDs.)"""
    addr_key = F.lower(F.regexp_replace("address", r"[^0-9a-zA-Z]", ""))
    return (valid
            .withColumn("_addr_key", addr_key)
            .withColumn("_rn", F.row_number().over(
                Window.partitionBy("brand_id", "_addr_key", "postal_code")
                      .orderBy(F.desc("_coord_precision"), "store_id")))
            .filter("_rn = 1")
            .select(
                _fingerprint(F.col("brand_id"), F.col("_addr_key"), F.col("postal_code")).alias("location_id"),
                "brand_id", "store_id", "address", "city", "state", "postal_code",
                "latitude", "longitude", "coord_fix", F.col("_dq_warnings").alias("dq_warnings"),
                F.current_timestamp().alias("_processed_at"),
            ))


# ---------------------------------------------------------------------------
# Orchestration
# ---------------------------------------------------------------------------
def run_silver(spark: SparkSession, settings: Settings, sink) -> dict[str, int]:
    bronze = lambda name: sink.read("bronze", name)  # noqa: E731

    brands = clean_brands(bronze("ref_brands"))
    match_keys = build_brand_match_keys(brands, bronze("ref_brand_aliases"))

    partner, partner_dupes = clean_partner(bronze("partner_promotions"), match_keys, brands)
    crowd = clean_crowd(bronze("crowd_promotions"), match_keys, brands)
    offer_eval = evaluate(partner.unionByName(crowd), OFFER_RULES)
    offers_ok, offers_bad = split(offer_eval)
    offers = merge_offers(spark, offers_ok)

    loc_eval = evaluate(clean_locations(bronze("store_locations"), match_keys, brands), LOCATION_RULES)
    locs_ok, locs_bad = split(loc_eval)
    locations = dedupe_locations(locs_ok)

    quarantine = (to_quarantine(offers_bad, "offer_candidates", "raw_brand")
                  .unionByName(to_quarantine(locs_bad, "store_locations", "store_id")))

    # Duplicate removal is part of the data-quality story too: record it.
    loc_dupes = locs_ok.count() - locations.count()
    # Built with Spark expressions (not createDataFrame on Python tuples) so it stays in
    # the JVM -- no Python worker processes, which crash on Windows local Spark.
    def info_row(table: str, check: str, n: int) -> Column:
        return F.struct(F.lit(table).alias("table_name"), F.lit(check).alias("check_name"),
                        F.lit("info").alias("severity"), F.lit(n).cast("long").alias("failed_rows"),
                        F.lit(None).cast("long").alias("total_rows"))
    dedupe_rows = spark.range(1).select(F.inline(F.array(
        info_row("partner_promotions", "exact_duplicates_removed", partner_dupes),
        info_row("store_locations", "near_duplicates_removed", loc_dupes),
    )))
    dq_results = (summarize(offer_eval, "offer_candidates", OFFER_RULES)
                  .unionByName(summarize(loc_eval, "store_locations", LOCATION_RULES))
                  .unionByName(dedupe_rows)
                  .withColumn("checked_at", F.current_timestamp()))

    return {
        "brands": sink.write(brands, "silver", "brands"),
        "brand_match_keys": sink.write(match_keys, "silver", "brand_match_keys"),
        "offers": sink.write(offers, "silver", "offers"),
        "locations": sink.write(locations, "silver", "locations"),
        "quarantine": sink.write(quarantine, "silver", "quarantine"),
        "dq_results": sink.write(dq_results, "silver", "dq_results"),
    }
