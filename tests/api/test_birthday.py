from datetime import date

import pytest

from freebie_api.birthday import birthday_params, occurrence


def test_today_is_birthday():
    p = birthday_params(date(2000, 12, 1), date(2026, 12, 1))
    assert p["days_since_prev"] == 0          # today counts as the most recent birthday
    assert p["days_until_next"] == 365
    assert (p["age_prev"], p["age_next"]) == (26, 27)


def test_birthday_later_this_year():
    p = birthday_params(date(2000, 12, 20), date(2026, 12, 1))
    assert p["days_until_next"] == 19
    assert p["days_since_prev"] == 346
    assert (p["next_dom"], p["next_month_len"]) == (20, 31)
    assert (p["age_prev"], p["age_next"]) == (25, 26)


def test_across_new_year():
    p = birthday_params(date(1999, 1, 2), date(2026, 12, 30))
    assert p["days_until_next"] == 3          # Jan 2, 2027
    assert p["days_since_prev"] == 362        # Jan 2, 2026


def test_leap_day_birthday_in_non_leap_year():
    assert occurrence(date(2004, 2, 29), 2027) == date(2027, 2, 28)
    assert occurrence(date(2004, 2, 29), 2028) == date(2028, 2, 29)
    p = birthday_params(date(2004, 2, 29), date(2027, 2, 10))
    assert (p["next_dom"], p["next_month_len"], p["days_until_next"]) == (28, 28, 18)


def test_future_birthday_rejected():
    with pytest.raises(ValueError):
        birthday_params(date(2030, 1, 1), date(2026, 12, 1))
