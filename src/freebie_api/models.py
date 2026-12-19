"""Request/response shapes. Pydantic validates input at the edge, so the SQL layer only
ever sees well-typed, bounded values (and parameter binding prevents SQL injection)."""

from __future__ import annotations

from datetime import date
from typing import Literal

from pydantic import BaseModel, Field

Status = Literal["redeem_now", "join_and_redeem", "sign_up_by", "upcoming", "missed_signup", "age_ineligible"]


class Location(BaseModel):
    lat: float = Field(ge=-90, le=90)
    lon: float = Field(ge=-180, le=180)


class SearchRequest(BaseModel):
    location: Location
    birthday: date
    radius_km: float = Field(default=8.0, gt=0, le=50)
    memberships: list[str] = Field(default_factory=list, description="brand_ids the user has joined")
    categories: list[str] = Field(default_factory=list, description="filter; empty = all")
    preferred_categories: list[str] = Field(default_factory=list, description="boost in ranking")
    include_ineligible: bool = False
    limit: int = Field(default=50, ge=1, le=200)
    today: date | None = Field(default=None, description="override 'today' (demos/tests)")


class Offer(BaseModel):
    offer_id: str
    brand_id: str
    brand_name: str
    category: str
    title: str
    reward_type: str | None
    est_value_usd: float
    requires_membership: bool
    signup_lead_days: int
    window_label: str
    purchase_required: bool
    confidence: float
    # nearest store
    location_id: str
    address: str
    city: str
    state: str
    postal_code: str | None
    latitude: float
    longitude: float
    distance_km: float
    stores_in_radius: int
    # eligibility
    status: Status
    is_member: bool
    window_opens: date
    window_closes: date
    signup_deadline: date | None
    score: float
    reasons: list[str]


class Summary(BaseModel):
    offers_found: int
    value_redeemable_now_usd: float = Field(description="redeem_now + join_and_redeem")
    value_upcoming_usd: float = Field(description="upcoming + sign_up_by")
    by_status: dict[str, int]
    action_items: list[str] = Field(description="time-sensitive things to do, most urgent first")


class SearchResponse(BaseModel):
    as_of: date
    backend: str
    summary: Summary
    offers: list[Offer]


class Brand(BaseModel):
    brand_id: str
    brand_name: str
    category: str
    has_birthday_offer: bool
    location_count: int
    requires_membership: bool | None
    signup_lead_days: int | None
