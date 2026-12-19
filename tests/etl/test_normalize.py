"""Unit tests for column normalizers: every messy variant the generator emits, plus edge cases."""

from decimal import Decimal

import pytest

from freebie_etl.normalize import (
    brand_key, normalize_category, normalize_state, parse_bool, parse_date_multi, parse_double,
    parse_int_or_zero, parse_max_age, parse_min_age, parse_money, parse_window, zip5,
)
from tests.helpers import apply


def test_brand_key(spark):
    cases = {
        "STARBUCKS": "starbucks",
        "Starbucks #1014": "starbucks",
        "Starbucks - Washington": "starbucks",
        "  AMC Theatres  ": "amc theatres",
        "Dunkin'": "dunkin",
        "&pizza": "and pizza",
        "AND PIZZA": "and pizza",
        "Chick-fil-A - North Bethesda": "chick fil a",   # spaced dash = suffix; inner dashes kept
        "BJ's Restaurant & Brewhouse": "bjs restaurant and brewhouse",
        "Baskin-Robbins #1203": "baskin robbins",
    }
    assert apply(spark, brand_key, list(cases)) == list(cases.values())


def test_parse_money(spark):
    raw = ["$7.00", "7.00", "$7", "7 USD", "~$8", "USD 7.50", "free", None]
    expected = [Decimal("7.00"), Decimal("7.00"), Decimal("7.00"), Decimal("7.00"),
                Decimal("8.00"), Decimal("7.50"), None, None]
    assert apply(spark, parse_money, raw) == expected


def test_parse_bool(spark):
    raw = ["Yes", "Y", "TRUE", "y", " yes ", "No", "N", "FALSE", "", None, "maybe"]
    assert apply(spark, parse_bool, raw) == [True] * 5 + [False] * 5 + [None]


def test_parse_int_or_zero(spark):
    assert apply(spark, parse_int_or_zero, ["14", "0", "", "none", None, "7 days"]) == [14, 0, 0, 0, 0, 7]


def test_parse_double_is_ansi_safe(spark):
    # Under ANSI mode a plain CAST('n/a' AS DOUBLE) would raise; this must return NULL.
    assert apply(spark, parse_double, ["38.98", "-77.1", "0", "", "NULL", "n/a", None]) == \
        [38.98, -77.1, 0.0, None, None, None, None]


@pytest.mark.parametrize("text,expected", [
    ("Birthday only", ("day_of", 0, 0)),
    ("Day of birthday", ("day_of", 0, 0)),
    ("On your birthday", ("day_of", 0, 0)),
    ("Birthday month", ("month_of", None, None)),
    ("Entire birthday month", ("month_of", None, None)),
    ("Any day in your birthday month", ("month_of", None, None)),
    ("7 days before/after", ("range", 7, 7)),
    ("Within 3 days of birthday", ("range", 3, 3)),
    ("+/- 7 days", ("range", 7, 7)),
    ("Up to 14 days after", ("range", 0, 14)),
    ("Birthday + 7 days", ("range", 0, 7)),
    ("Valid 30 days from birthday", ("range", 0, 30)),
    ("3 days before to 5 days after", ("range", 3, 5)),
    ("whenever you like", (None, None, None)),
])
def test_parse_window(spark, text, expected):
    row = apply(spark, parse_window, [text])[0]
    assert (row["window_type"], row["days_before"], row["days_after"]) == expected


def test_parse_ages(spark):
    raw = ["21+", "Ages 18+", "Must be 18 or older", "12 and under", "Kids 12 & under", "Ages 0-12", "", None]
    assert apply(spark, parse_min_age, raw) == [21, 18, 18, None, None, None, None, None]
    assert apply(spark, parse_max_age, raw) == [None, None, None, 12, 12, 12, None, None]


def test_parse_date_multi(spark):
    out = apply(spark, parse_date_multi, ["2026-10-01", "10/01/2026", "Oct 1, 2026", "garbage", None])
    assert [d.isoformat() if d else None for d in out] == ["2026-10-01"] * 3 + [None, None]


def test_normalize_category_order_matters(spark):
    raw = ["Restaurant - Fast Casual", "Casual Dining", "Coffee & Tea", "bakery & donuts",
           "Ice Cream & Sweets", "Quick Service", "fast_food", "fast-casual", "Movies/Entertainment",
           "Cosmetics", "Shopping", "astrology"]
    assert apply(spark, normalize_category, raw) == [
        "fast_casual", "restaurant", "coffee", "bakery", "dessert", "fast_food", "fast_food",
        "fast_casual", "entertainment", "beauty", "retail", None]


def test_normalize_state_and_zip(spark):
    assert apply(spark, normalize_state, ["MD", "Maryland", "md", "MD ", "DC", "D.C.", "Washington DC",
                                          "VA", "Virginia", "va", "PA"]) == \
        ["MD"] * 4 + ["DC"] * 3 + ["VA"] * 3 + [None]
    assert apply(spark, zip5, ["20814", "20814-1234", " 22201 ", "abc", None]) == \
        ["20814", "20814", "22201", None, None]
