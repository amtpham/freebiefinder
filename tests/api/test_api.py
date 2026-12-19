"""HTTP-level tests against the real local gold layer (data/local/freebie.duckdb)."""

import math

import pytest
from fastapi.testclient import TestClient

from freebie_etl.config import REPO_ROOT

pytestmark = pytest.mark.skipif(
    not (REPO_ROOT / "data" / "local" / "freebie.duckdb").exists(),
    reason="run scripts/run_local_pipeline.py first",
)

SILVER_SPRING = {"lat": 38.9907, "lon": -77.0261}


@pytest.fixture(scope="module")
def client():
    from freebie_api.main import app
    with TestClient(app) as c:
        yield c


def search(client, **overrides):
    body = {"location": SILVER_SPRING, "birthday": "1998-12-12", "today": "2026-12-01", "radius_km": 8} | overrides
    return client.post("/api/offers/search", json=body)


def haversine_km(lat1, lon1, lat2, lon2):
    p1, p2 = math.radians(lat1), math.radians(lat2)
    a = math.sin((p2 - p1) / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(math.radians(lon2 - lon1) / 2) ** 2
    return 2 * 6371.0 * math.asin(math.sqrt(a))


def test_health(client):
    body = client.get("/api/health").json()
    assert body == {"status": "ok", "backend": "duckdb", "offer_locations": 145}


def test_brands_and_categories(client):
    brands = client.get("/api/brands").json()
    assert len(brands) == 27
    assert {b["brand_id"] for b in brands if not b["has_birthday_offer"]} == {"dave_busters", "dennys"}
    assert len(client.get("/api/categories").json()) == 9


def test_search_results_sorted_within_radius_and_distance_correct(client):
    offers = search(client).json()["offers"]
    assert offers, "expected offers near Silver Spring"
    assert [o["score"] for o in offers] == sorted((o["score"] for o in offers), reverse=True)
    for o in offers:
        assert o["distance_km"] <= 8
        # SQL haversine must agree with an independent Python implementation
        assert o["distance_km"] == pytest.approx(
            haversine_km(SILVER_SPRING["lat"], SILVER_SPRING["lon"], o["latitude"], o["longitude"]), abs=0.01)


def test_one_result_per_offer(client):
    offers = search(client, radius_km=25).json()["offers"]
    assert len({o["offer_id"] for o in offers}) == len(offers)


def test_category_filter_and_membership_effect(client):
    coffee = search(client, categories=["coffee"]).json()["offers"]
    assert coffee and {o["category"] for o in coffee} == {"coffee"}
    sb = lambda resp: next(o for o in resp.json()["offers"] if o["brand_id"] == "starbucks")  # noqa: E731
    assert sb(search(client, memberships=["starbucks"]))["status"] == "upcoming"
    assert sb(search(client, memberships=[]))["status"] == "sign_up_by"


@pytest.mark.parametrize("override", [
    {"birthday": "2099-01-01"},                    # future birthday
    {"location": {"lat": 120, "lon": 0}},          # impossible latitude
    {"radius_km": 0},                              # non-positive radius
])
def test_invalid_input_rejected(client, override):
    assert search(client, **override).status_code == 422
