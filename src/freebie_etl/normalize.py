"""
Column-level normalizers: each takes a messy string Column and returns a clean Column.

All of these are native Spark expressions (regexp_extract, CASE WHEN, ...), not Python
UDFs, so they run inside the JVM/Photon and work on Windows local Spark too.

ANSI mode (default in Spark 4 / Databricks serverless) makes CAST('n/a' AS DOUBLE)
*throw* instead of returning NULL. So every cast below is guarded: a regex proves the
string is numeric first, or a try_* function is used.
"""

from __future__ import annotations

from pyspark.sql import Column
from pyspark.sql import functions as F

NUMBER = r"-?\d+(?:\.\d+)?"


def _extract_int(text: Column, pattern: str, group: int = 1) -> Column:
    """regexp_extract returns '' on no match -> turn that into NULL, then cast safely."""
    return F.nullif(F.regexp_extract(text, pattern, group), F.lit("")).cast("int")


# ---------------------------------------------------------------------------
# Brands
# ---------------------------------------------------------------------------
def brand_key(name: Column) -> Column:
    """Rule-based match key. Handles *systematic* noise only:
         'STARBUCKS #1014'          -> 'starbucks'
         'Starbucks - Washington'   -> 'starbucks'
         "  Dunkin'  "              -> 'dunkin'
         '&pizza'                   -> 'and pizza'
       Semantic aliases ('Jamba Juice' -> jamba) come from the curated alias table.
    """
    c = F.lower(F.trim(name))
    c = F.regexp_replace(c, r"\s+#\s*\d+.*$", "")     # store number suffix
    c = F.regexp_replace(c, r"\s+-\s+.*$", "")        # " - Neighborhood" suffix (spaced dash only:
    #                                                   keeps 'chick-fil-a', 'baskin-robbins')
    c = F.regexp_replace(c, "&", " and ")
    c = F.regexp_replace(c, "['’]", "")               # apostrophes: dunkin' -> dunkin
    c = F.regexp_replace(c, r"[^a-z0-9]+", " ")       # remaining punctuation -> space
    return F.trim(F.regexp_replace(c, r"\s+", " "))


# ---------------------------------------------------------------------------
# Scalars
# ---------------------------------------------------------------------------
def parse_money(text: Column) -> Column:
    """'$7.00', '7 USD', '~$8', 'USD 7.00' -> 7.00 (decimal). Regex guarantees a safe cast."""
    return F.nullif(F.regexp_extract(text, r"(\d+(?:\.\d+)?)", 1), F.lit("")).cast("decimal(8,2)")


def parse_bool(text: Column) -> Column:
    """'Yes'/'Y'/'TRUE' -> true; 'No'/'N'/'FALSE'/''/NULL -> false; anything else -> NULL."""
    t = F.lower(F.trim(text))
    return (F.when(t.isin("yes", "y", "true", "1"), F.lit(True))
             .when(t.isNull() | t.isin("no", "n", "false", "0", ""), F.lit(False)))


def parse_int_or_zero(text: Column) -> Column:
    """'14' -> 14; '', 'none', NULL -> 0."""
    return F.coalesce(_extract_int(text, r"(\d+)"), F.lit(0))


def parse_double(text: Column) -> Column:
    """'38.98' -> 38.98; 'n/a', 'NULL', '' -> NULL (no ANSI cast error)."""
    t = F.trim(text)
    return F.when(t.rlike(rf"^{NUMBER}$"), t.cast("double"))


def parse_date_multi(text: Column) -> Column:
    """Try each format seen in the wild; first that parses wins. try_to_timestamp
    returns NULL on mismatch instead of throwing (ANSI-safe)."""
    t = F.trim(text)
    return F.to_date(F.coalesce(
        F.try_to_timestamp(t, F.lit("yyyy-MM-dd")),
        F.try_to_timestamp(t, F.lit("MM/dd/yyyy")),
        F.try_to_timestamp(t, F.lit("MMM d, yyyy")),
    ))


# ---------------------------------------------------------------------------
# Redemption window: free text -> (window_type, days_before, days_after)
# ---------------------------------------------------------------------------
_B2A = r"(\d+)\s*days?\s+before\s+to\s+(\d+)\s*days?\s+after"
_SYMMETRIC = [r"(\d+)\s*days?\s+before\s*/\s*after", r"within\s+(\d+)\s*days?", r"\+/-\s*(\d+)"]
_AFTER_ONLY = [r"up to\s+(\d+)\s*days?\s+after", r"birthday\s*\+\s*(\d+)", r"valid\s+(\d+)\s*days?"]
_DAY_OF = r"birthday only|day of (?:your )?birthday|on your birthday|^birthday$"


def parse_window(text: Column) -> Column:
    """Returns struct<window_type, days_before, days_after>.
         'Birthday month'              -> ('month_of', NULL, NULL)  (bounds depend on the user's birthday)
         '7 days before/after'         -> ('range', 7, 7)
         'Up to 14 days after'         -> ('range', 0, 14)
         '3 days before to 5 days after' -> ('range', 3, 5)
         'On your birthday'            -> ('day_of', 0, 0)
         unrecognized                  -> (NULL, NULL, NULL)  -> quarantined by a DQ rule
    """
    t = F.lower(F.trim(text))
    sym = F.coalesce(*[_extract_int(t, p) for p in _SYMMETRIC])
    after = F.coalesce(*[_extract_int(t, p) for p in _AFTER_ONLY])
    b2a_before, b2a_after = _extract_int(t, _B2A, 1), _extract_int(t, _B2A, 2)

    is_month = t.contains("month")
    is_b2a, is_sym, is_after = b2a_before.isNotNull(), sym.isNotNull(), after.isNotNull()
    is_day = t.rlike(_DAY_OF)

    wtype = (F.when(is_month, "month_of")
              .when(is_b2a | is_sym | is_after, "range")
              .when(is_day, "day_of"))
    before = (F.when(is_month, None).when(is_b2a, b2a_before).when(is_sym, sym)
               .when(is_after, 0).when(is_day, 0))
    after_days = (F.when(is_month, None).when(is_b2a, b2a_after).when(is_sym, sym)
                   .when(is_after, after).when(is_day, 0))
    return F.struct(wtype.alias("window_type"), before.cast("int").alias("days_before"),
                    after_days.cast("int").alias("days_after"))


def parse_min_age(text: Column) -> Column:
    """'21+', 'Ages 18+', 'Must be 18 or older' -> 18."""
    return _extract_int(F.lower(text), r"(\d+)\s*(?:\+|or older)")


def parse_max_age(text: Column) -> Column:
    """'12 and under', 'Kids 12 & under', 'Ages 0-12' -> 12."""
    t = F.lower(text)
    return F.coalesce(_extract_int(t, r"(\d+)\s*(?:and|&)\s*under"), _extract_int(t, r"\d+\s*-\s*(\d+)"))


# ---------------------------------------------------------------------------
# Controlled vocabularies
# ---------------------------------------------------------------------------
# Ordered: first match wins. 'Restaurant - Fast Casual' must hit fast_casual before restaurant.
_CATEGORY_RULES = [
    ("fast_casual", r"fast casual"),
    ("fast_food", r"fast food|quick service"),
    ("coffee", r"coffee|tea"),
    ("bakery", r"bakery|donut|doughnut"),
    ("dessert", r"dessert|ice cream|sweets"),
    ("restaurant", r"restaurant|dining"),
    ("entertainment", r"entertainment|movie|games"),
    ("beauty", r"beauty|cosmetic"),
    ("retail", r"retail|shopping"),
]


def normalize_category(text: Column) -> Column:
    t = F.regexp_replace(F.lower(F.trim(text)), r"[_\-]", " ")
    expr = None
    for category, pattern in _CATEGORY_RULES:
        expr = (F.when(t.rlike(pattern), category) if expr is None
                else expr.when(t.rlike(pattern), category))
    return expr


def normalize_state(text: Column) -> Column:
    """'MD', 'Maryland', 'md ', 'D.C.', 'Washington DC', 'va' -> 'MD' / 'DC' / 'VA'."""
    s = F.upper(F.regexp_replace(F.trim(text), r"[.\s]", ""))
    return (F.when(s.isin("MD", "MARYLAND"), "MD")
             .when(s.isin("VA", "VIRGINIA"), "VA")
             .when(s.isin("DC", "WASHINGTONDC", "DISTRICTOFCOLUMBIA"), "DC"))


def zip5(text: Column) -> Column:
    """'20814-1234' -> '20814'."""
    return F.nullif(F.regexp_extract(F.trim(text), r"^(\d{5})", 1), F.lit(""))
