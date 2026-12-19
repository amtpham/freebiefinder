"""
Pins the eligibility rules in search_offers.sql to exact expected statuses.

A hand-built gold.offer_locations (every offer at the user's location, so distance is 0)
is written to a throwaway DuckDB file, and the *real* SQL runs against it through the
real service layer. Each scenario is a birthday relative to a fixed "today".
"""

from datetime import date

import duckdb
import pytest

from freebie_api.db import DuckDBBackend
from freebie_api.models import Location, SearchRequest
from freebie_api.service import search

HERE = Location(lat=38.99, lon=-77.03)
TODAY = date(2026, 12, 1)

# offer_id: (window_type, days_before, days_after, requires_membership, lead_days, min_age, max_age)
OFFERS = {
    "a_day_of":        ("day_of",   0, 0,    True, 0,  None, None),
    "b_day_of_lead0":  ("day_of",   0, 0,    True, 0,  None, None),
    "c_week_lead14":   ("range",    3, 3,    True, 14, None, None),
    "d_month":         ("month_of", None, None, True, 0, None, None),
    "e_after7":        ("range",    0, 7,    True, 0,  None, None),
    "f_21_plus":       ("day_of",   0, 0,    True, 0,  21,   None),
    "g_kids_month":    ("month_of", None, None, True, 0, None, 12),
    "i_no_membership": ("day_of",   0, 0,    False, 0, None, None),
    "j_month_lead7":   ("month_of", None, None, True, 7, None, None),
}
MEMBER_OF = ["a_day_of", "d_month", "e_after7", "f_21_plus", "g_kids_month"]


@pytest.fixture(scope="module")
def backend(tmp_path_factory):
    path = tmp_path_factory.mktemp("gold") / "test.duckdb"
    con = duckdb.connect(str(path))
    con.execute("CREATE SCHEMA gold")
    con.execute("""
        CREATE TABLE gold.offer_locations (
          offer_id VARCHAR, location_id VARCHAR, brand_id VARCHAR, brand_name VARCHAR, category VARCHAR,
          title VARCHAR, reward_type VARCHAR, est_value_usd DECIMAL(8,2), requires_membership BOOLEAN,
          signup_lead_days INT, window_type VARCHAR, days_before INT, days_after INT, window_label VARCHAR,
          min_age INT, max_age INT, purchase_required BOOLEAN, confidence DECIMAL(3,2),
          address VARCHAR, city VARCHAR, state VARCHAR, postal_code VARCHAR, latitude DOUBLE, longitude DOUBLE)
    """)
    for oid, (wt, before, after, member, lead, min_age, max_age) in OFFERS.items():
        con.execute(
            "INSERT INTO gold.offer_locations VALUES (?, ?, ?, ?, 'dessert', 'Test offer', 'free_item', 10, ?, ?, ?, ?, ?, "
            "'label', ?, ?, FALSE, 1.0, '1 Main St', 'Silver Spring', 'MD', '20910', ?, ?)",
            [oid, f"loc_{oid}", oid, oid, member, lead, wt, before, after, min_age, max_age, HERE.lat, HERE.lon])
    con.close()
    return DuckDBBackend(path)


def run(backend, birthday: date, today: date = TODAY) -> dict:
    req = SearchRequest(location=HERE, birthday=birthday, today=today, memberships=MEMBER_OF,
                        include_ineligible=True, radius_km=1)
    return {o.offer_id: o for o in search(backend, req).offers}


def statuses(offers: dict) -> dict:
    return {k: v.status for k, v in offers.items()}


def test_today_is_the_birthday(backend):
    o = run(backend, date(2000, 12, 1))       # turning 26 today
    assert statuses(o) == {
        "a_day_of": "redeem_now",
        "b_day_of_lead0": "join_and_redeem",     # not a member, but no notice needed
        "c_week_lead14": "missed_signup",        # needed to join 14 days ago
        "d_month": "redeem_now",
        "e_after7": "redeem_now",
        "f_21_plus": "redeem_now",               # 26 >= 21
        "g_kids_month": "age_ineligible",        # 26 > 12
        "i_no_membership": "redeem_now",         # no program required
        "j_month_lead7": "missed_signup",        # birthday is today; 7 days' notice impossible
    }
    assert o["a_day_of"].window_closes == TODAY  # last day
    assert o["d_month"].window_closes == date(2026, 12, 31)
    assert o["e_after7"].window_closes == date(2026, 12, 8)


def test_birthday_in_19_days(backend):
    o = run(backend, date(2000, 12, 20))
    s = statuses(o)
    assert s["a_day_of"] == "upcoming"
    assert o["a_day_of"].window_opens == date(2026, 12, 20)
    assert s["b_day_of_lead0"] == "sign_up_by"
    assert s["c_week_lead14"] == "sign_up_by"
    assert o["c_week_lead14"].signup_deadline == date(2026, 12, 6)    # Dec 20 - 14 days
    assert o["c_week_lead14"].window_opens == date(2026, 12, 17)      # 3 days before
    assert s["d_month"] == "redeem_now"                               # December is the birthday month
    assert (o["d_month"].window_opens, o["d_month"].window_closes) == (date(2026, 12, 1), date(2026, 12, 31))
    assert s["j_month_lead7"] == "join_and_redeem"                    # window open AND still 19 >= 7 days' notice


def test_birthday_three_days_ago(backend):
    o = run(backend, date(2000, 11, 28))
    s = statuses(o)
    assert s["e_after7"] == "redeem_now"                              # "up to 7 days after" still open
    assert o["e_after7"].window_closes == date(2026, 12, 5)
    assert s["c_week_lead14"] == "missed_signup"                      # inside +/-3 window, never joined
    assert s["a_day_of"] == "upcoming"                                # next one: Nov 28, 2027
    assert o["a_day_of"].window_opens == date(2027, 11, 28)


def test_signup_deadline_already_passed_for_upcoming_window(backend):
    s = statuses(run(backend, date(2000, 12, 10)))                    # 9 days away, needs 14
    assert s["c_week_lead14"] == "missed_signup"


def test_leap_day_birthday_month_window(backend):
    o = run(backend, date(2004, 2, 29), today=date(2027, 2, 10))      # 2027 is not a leap year
    assert o["d_month"].status == "redeem_now"
    assert (o["d_month"].window_opens, o["d_month"].window_closes) == (date(2027, 2, 1), date(2027, 2, 28))


def test_ineligible_hidden_by_default(backend):
    req = SearchRequest(location=HERE, birthday=date(2000, 12, 1), today=TODAY, memberships=MEMBER_OF, radius_km=1)
    found = {o.status for o in search(backend, req).offers}
    assert not found & {"missed_signup", "age_ineligible"}


def test_ranking_prefers_redeemable_now(backend):
    """Same value, same distance: redeem_now must outrank upcoming."""
    offers = list(run(backend, date(2000, 12, 20)).values())
    assert offers == sorted(offers, key=lambda o: -o.score)
    assert next(o for o in offers if o.offer_id == "d_month").score > \
        next(o for o in offers if o.offer_id == "a_day_of").score
