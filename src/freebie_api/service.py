"""
Business layer: turn a validated request into SQL parameters, run the query, and shape
the rows into a response (dates, human-readable reasons, summary).

The decisions (eligibility, ranking) live in SQL; this module only translates.
"""

from __future__ import annotations

import math
from collections import Counter
from datetime import date, timedelta

from freebie_api.birthday import birthday_params
from freebie_api.db import Backend, load_sql
from freebie_api.models import Offer, SearchRequest, SearchResponse, Summary

KM_PER_DEG_LAT = 111.0
DISTANCE_SCALE_KM = 5.0   # score halves at this distance


def bounding_box(lat: float, lon: float, radius_km: float) -> dict[str, float]:
    """Lat/lon box enclosing the search circle. Longitude degrees shrink by cos(latitude)."""
    dlat = radius_km / KM_PER_DEG_LAT
    dlon = radius_km / (KM_PER_DEG_LAT * max(math.cos(math.radians(lat)), 1e-6))
    return {"lat_min": lat - dlat, "lat_max": lat + dlat, "lon_min": lon - dlon, "lon_max": lon + dlon}


def _csv(values: list[str]) -> str:
    # Values are brand_ids/categories (slugs). Commas would break INSTR matching, so drop them.
    return ",".join(v.strip().replace(",", "") for v in values if v.strip())


def build_params(req: SearchRequest, today: date) -> dict:
    return {
        "lat": req.location.lat,
        "lon": req.location.lon,
        "radius_km": req.radius_km,
        **bounding_box(req.location.lat, req.location.lon, req.radius_km),
        "categories": _csv(req.categories),
        "preferred_categories": _csv(req.preferred_categories),
        "memberships": _csv(req.memberships),
        **birthday_params(req.birthday, today),
        "distance_scale_km": DISTANCE_SCALE_KM,
        "include_ineligible": req.include_ineligible,
    }


def _fmt(d: date) -> str:
    """'Dec 5' -- portable (strftime's %-d no-padding flag doesn't exist on Windows)."""
    return f"{d:%b} {d.day}"


def _reasons(row: dict, opens: date, closes: date, deadline: date | None, preferred: set[str]) -> list[str]:
    status = row["status"]
    days_left = row["closes_in_days"]
    out = []
    if status == "redeem_now":
        out.append("Open now" + (" -- last day!" if days_left == 0 else f" -- {days_left + 1} days left (through {_fmt(closes)})"))
    elif status == "join_and_redeem":
        out.append(f"Open now -- join the rewards program first, then redeem by {_fmt(closes)}")
    elif status == "sign_up_by":
        lead = row["signup_lead_days"]
        notice = f"needs {lead} days' notice" if lead else "join any time before your birthday"
        out.append(f"Join by {_fmt(deadline)} ({notice}) to redeem {_fmt(opens)}-{_fmt(closes)}")
    elif status == "upcoming":
        out.append(f"Opens {_fmt(opens)} ({row['opens_in_days']} days)")
    elif status == "missed_signup":
        out.append("Signup deadline passed for this birthday -- join now for next year")
    elif status == "age_ineligible":
        out.append("Not available at your age")
    out.append(f"{row['distance_km']:.1f} km away"
               + (f" ({row['stores_in_radius']} stores nearby)" if row["stores_in_radius"] > 1 else ""))
    if row["category"] in preferred:
        out.append(f"Matches your favorite: {row['category'].replace('_', ' ')}")
    if row["purchase_required"]:
        out.append("Purchase required")
    return out


def search(backend: Backend, req: SearchRequest) -> SearchResponse:
    today = req.today or date.today()
    rows = backend.query(load_sql("search_offers"), build_params(req, today))[: req.limit]
    preferred = set(req.preferred_categories)

    offers = []
    for r in rows:
        opens, closes = today + timedelta(days=r["opens_in_days"]), today + timedelta(days=r["closes_in_days"])
        deadline = (today + timedelta(days=r["signup_deadline_in_days"])
                    if r["requires_membership"] and not r["is_member"] else None)
        offers.append(Offer(
            **{k: r[k] for k in Offer.model_fields if k in r},
            window_opens=opens, window_closes=closes, signup_deadline=deadline,
            reasons=_reasons(r, opens, closes, deadline, preferred),
        ))

    return SearchResponse(as_of=today, backend=backend.name, summary=summarize(offers, today), offers=offers)


def summarize(offers: list[Offer], today: date) -> Summary:
    by_status = Counter(o.status for o in offers)
    now = sum(o.est_value_usd for o in offers if o.status in ("redeem_now", "join_and_redeem"))
    later = sum(o.est_value_usd for o in offers if o.status in ("upcoming", "sign_up_by"))

    # Only genuinely time-sensitive items: a deadline within a week, or a window about to close.
    actions: list[tuple[int, str]] = []
    for o in offers:
        if o.status == "sign_up_by" and o.signup_deadline:
            days = (o.signup_deadline - today).days
            if days <= 7:
                actions.append((days, f"Join {o.brand_name} rewards by {_fmt(o.signup_deadline)} to get: {o.title}"))
        elif o.status in ("redeem_now", "join_and_redeem"):
            days = (o.window_closes - today).days
            if days <= 3:
                actions.append((days, f"Redeem {o.brand_name} by {_fmt(o.window_closes)}: {o.title}"))
    actions.sort(key=lambda a: a[0])

    return Summary(offers_found=len(offers), value_redeemable_now_usd=round(now, 2),
                   value_upcoming_usd=round(later, 2), by_status=dict(by_status),
                   action_items=[a[1] for a in actions[:5]])
