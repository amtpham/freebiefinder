"""
Gold tests: grain (one row per what?), referential integrity, and aggregation correctness.
These are the checks that catch silent SQL bugs -- fan-out, dropped rows from inner joins,
double counting -- which never raise errors on their own.
"""

import pytest

from freebie_etl.bronze import run_bronze
from freebie_etl.config import Settings
from freebie_etl.gold import GOLD_TABLES, render, run_gold
from freebie_etl.silver import run_silver
from tests.helpers import MemorySink


@pytest.fixture(scope="module")
def gold(spark, settings):
    sink = MemorySink()
    for run in (run_bronze, run_silver, run_gold):
        run(spark, settings, sink)
    return {name: df for (layer, name), df in sink.tables.items() if layer == "gold"}


def scalar(df, expr):
    return df.selectExpr(f"{expr} AS v").first()["v"]


# --- SQL rendering -------------------------------------------------------------------

def test_render_sql_resolves_per_environment():
    sql = "SELECT * FROM ${silver}.offers JOIN ${gold}.dim_brand USING (brand_id)"
    assert Settings.local().render_sql(sql) == "SELECT * FROM silver_offers JOIN gold_dim_brand USING (brand_id)"
    assert Settings.databricks("workspace", "freebie").render_sql(sql) == \
        "SELECT * FROM workspace.freebie_silver.offers JOIN workspace.freebie_gold.dim_brand USING (brand_id)"


def test_every_gold_table_has_one_sql_file_and_no_unrendered_refs():
    for t in GOLD_TABLES:
        assert "${" not in render(t, Settings.local()), t.name


# --- Grain: exactly one row per key ----------------------------------------------------

@pytest.mark.parametrize("table,keys", [
    ("dim_brand", ["brand_id"]),
    ("dim_location", ["location_id"]),
    ("dim_offer", ["offer_id"]),
    ("offer_locations", ["offer_id", "location_id"]),
    ("category_summary", ["category"]),
    ("city_coverage", ["state", "city"]),
])
def test_grain(gold, table, keys):
    df = gold[table]
    assert df.select(*keys).distinct().count() == df.count(), f"{table} has duplicate {keys}"


# --- Joins neither drop nor multiply rows ------------------------------------------------

def test_dims_keep_every_silver_row(gold, expectations):
    assert gold["dim_brand"].count() == expectations["brands_in_master"]   # LEFT JOINs keep gaps visible
    assert gold["dim_location"].count() == expectations["silver_expected"]["valid_locations"]
    assert gold["dim_offer"].count() == expectations["silver_expected"]["distinct_offers"]


def test_brands_without_offers_are_flagged_not_dropped(gold, expectations):
    flagged = {r.brand_id for r in gold["dim_brand"].filter("NOT has_birthday_offer").collect()}
    assert flagged == set(expectations["brands_without_offers"])


def test_offer_locations_is_exact_offer_store_product(gold):
    """Rows = sum of store counts over brands that have an offer. More = fan-out; fewer = lost rows."""
    expected = scalar(gold["dim_brand"].filter("has_birthday_offer"), "sum(location_count)")
    assert gold["offer_locations"].count() == expected


def test_serving_table_ready_for_geo_queries(gold):
    ol = gold["offer_locations"]
    assert ol.filter("latitude IS NULL OR longitude IS NULL OR window_type IS NULL OR est_value_usd IS NULL").count() == 0


# --- Aggregates don't double count ------------------------------------------------------

def test_category_summary_reconciles_to_dim_offer(gold):
    cs, offers = gold["category_summary"], gold["dim_offer"]
    assert scalar(cs, "sum(offers)") == offers.count()
    assert scalar(cs, "sum(total_value_usd)") == scalar(offers, "sum(est_value_usd)")


def test_city_value_counts_each_brand_once(gold):
    """A city's potential value must equal the sum over its DISTINCT brands, however many stores."""
    ol = gold["offer_locations"]
    for row in gold["city_coverage"].collect():
        city = ol.filter(f"state = '{row.state}' AND city = '{row.city}'")
        per_brand = city.groupBy("brand_id").agg({"est_value_usd": "max"})
        assert row.potential_value_usd == scalar(per_brand, "sum(`max(est_value_usd)`)"), row.city
        assert row.brands_with_offers == per_brand.count()
