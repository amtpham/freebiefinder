"""
Birthday arithmetic, done once in Python and passed to SQL as plain integers.

Why not in SQL? Date functions are the least portable part of SQL (DATEDIFF argument
order, DATE_ADD return types, and leap years differ between Databricks and DuckDB).
Integers are identical everywhere, so the eligibility SQL runs unchanged on both.
"""

from __future__ import annotations

import calendar
from datetime import date


def occurrence(birthday: date, year: int) -> date:
    """The date a birthday is observed in `year`. Feb 29 birthdays fall on Feb 28 in
    non-leap years (a common convention; some programs use Mar 1)."""
    if birthday.month == 2 and birthday.day == 29 and not calendar.isleap(year):
        return date(year, 2, 28)
    return birthday.replace(year=year)


def birthday_params(birthday: date, today: date) -> dict[str, int]:
    """Today's position relative to the most recent and the next birthday.

    'Most recent' includes today: on your birthday, days_since_prev = 0.
    """
    if birthday > today:
        raise ValueError("birthday cannot be in the future")
    this_year = occurrence(birthday, today.year)
    if this_year <= today:
        prev, nxt = this_year, occurrence(birthday, today.year + 1)
    else:
        prev, nxt = occurrence(birthday, today.year - 1), this_year
    return {
        "days_since_prev": (today - prev).days,
        "days_until_next": (nxt - today).days,
        "prev_dom": prev.day,
        "next_dom": nxt.day,
        "prev_month_len": calendar.monthrange(prev.year, prev.month)[1],
        "next_month_len": calendar.monthrange(nxt.year, nxt.month)[1],
        "age_prev": prev.year - birthday.year,
        "age_next": nxt.year - birthday.year,
    }
