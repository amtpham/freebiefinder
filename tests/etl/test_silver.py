"""
Silver integration tests: run bronze + silver on the seed data and check the result
against the generator's answer key (expectations.json) and its ground-truth BRANDS.
"""

import importlib.util
from decimal import Decimal

import pytest

from freebie_etl.bronze import run_bronze
from freebie_etl.config import REPO_ROOT
from freebie_etl.silver import SERVICE_AREA, run_silver
from tests.helpers import MemorySink


@pytest.fixture(scope="module")
def silver(spark, settings):
    sink = MemorySink()
    run_bronze(spark, settings, sink)
    run_silver(spark, settings, sink)
    return {name: df for (layer, name), df in sink.tables.items() if layer == "silver"} | {
        f"bronze_{name}": df for (layer, name), df in sink.tables.items() if layer == "bronze"}


@pytest.fixture(scope="module")
def truth():
    """Ground-truth offer terms straight from the generator, keyed by brand_id."""
    spec = importlib.util.spec_from_file_location("gen", REPO_ROOT / "scripts" / "generate_seed_data.py")
    gen = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(gen)
    return {b[0]: b for b in gen.BRANDS}


# --- Counts match the answer key ----------------------------------------------------

def test_location_counts(silver, expectations):
    exp = expectations["silver_expected"]
    assert silver["locations"].count() == exp["valid_locations"]
    assert silver["quarantine"].filter("source_table = 'store_locations'").count() == exp["quarantined_locations"]


def test_offer_counts(silver, expectations):
    exp = expectations["silver_expected"]
    offers = silver["offers"]
    assert offers.count() == exp["distinct_offers"]
    assert offers.filter("source_count = 2").count() == exp["offers_in_both_sources"]
    assert silver["quarantine"].filter("source_table = 'offer_candidates'").count() == exp["quarantined_crowd_offers"]


def test_every_bronze_location_row_is_accounted_for(silver):
    """Row conservation: bronze = silver + quarantine + counted duplicates. Nothing vanishes."""
    bronze = silver["bronze_store_locations"].count()
    kept = silver["locations"].count()
    quarantined = silver["quarantine"].filter("source_table = 'store_locations'").count()
    dupes = silver["dq_results"].filter("check_name = 'near_duplicates_removed'").first()["failed_rows"]
    assert bronze == kept + quarantined + dupes


def test_quarantine_reasons_match_injected_defects(silver, expectations):
    d = expectations["defects_injected"]
    q = silver["quarantine"].filter("source_table = 'store_locations'")
    def n(reason):
        return q.filter(f"array_contains(reasons, '{reason}')").count()
    assert n("has_coordinates") == d["loc_missing_coords"]
    assert n("not_null_island") == d["loc_null_island"]
    assert n("brand_matched") == d["loc_unknown_brand"]
    # out-of-area rows fail in_service_area alone; null-island rows fail it too
    assert q.filter("reasons = array('in_service_area')").count() == d["loc_out_of_area"]


# --- Repairs and invariants ----------------------------------------------------------

def test_swapped_coordinates_repaired_not_rejected(silver, expectations):
    assert silver["locations"].filter("coord_fix = 'swapped_lat_lon'").count() == \
        expectations["defects_injected"]["loc_swapped_latlon"]


def test_all_locations_valid_and_in_area(silver):
    a = SERVICE_AREA
    bad = silver["locations"].filter(
        f"latitude IS NULL OR longitude IS NULL OR brand_id IS NULL OR state IS NULL "
        f"OR NOT (latitude BETWEEN {a['lat_min']} AND {a['lat_max']}) "
        f"OR NOT (longitude BETWEEN {a['lon_min']} AND {a['lon_max']})")
    assert bad.count() == 0


def test_keys_unique(silver):
    for table, key in [("offers", "offer_id"), ("offers", "brand_id"), ("locations", "location_id")]:
        df = silver[table]
        assert df.select(key).distinct().count() == df.count(), f"{table}.{key} not unique"


def test_no_dq_warning_on_unexpected_fields(silver):
    """value_usd drift is a *known* field now; nothing else unexpected in the seed data."""
    row = silver["dq_results"].filter("check_name = 'no_unexpected_fields'").first()
    assert row["failed_rows"] == 0


# --- Parsed values equal the generator's ground truth ----------------------------------

def test_offer_terms_match_ground_truth(silver, truth):
    mismatches = []
    for o in silver["offers"].collect():
        (_bid, _name, cat, _title, _rtype, value, member, lead, window, min_age, max_age, purchase, *_r) = truth[o.brand_id]
        expected_window = (window[0] if window[0] != "range" else "range",
                           0 if window[0] == "day_of" else (window[1] if window[0] == "range" else None),
                           0 if window[0] == "day_of" else (window[2] if window[0] == "range" else None))
        checks = {
            "category": (o.category, cat),
            "window": ((o.window_type, o.days_before, o.days_after), expected_window),
            "membership": (o.requires_membership, member),
            "lead_days": (o.signup_lead_days, lead),
            "min_age": (o.min_age, min_age),
            "max_age": (o.max_age, max_age),
            "purchase": (o.purchase_required, purchase),
        }
        # The partner feed carries official values; crowd-only values are deliberately noisy.
        if "partner_feed" in o.sources:
            checks["value"] = (o.est_value_usd, Decimal(f"{value:.2f}"))
        mismatches += [(o.brand_id, k, got, want) for k, (got, want) in checks.items() if got != want]
    assert mismatches == []
