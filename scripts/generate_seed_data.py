"""
Generate deterministic, intentionally messy seed data for FreebieFinder (DMV area).

Design principle: build the clean *ground truth* first, then render it the way
three different real-world sources would (each with its own quirks), and record
every defect we inject in data/expected/expectations.json. The silver-layer tests
later assert that the pipeline recovers the truth and quarantines exactly the
bad records we planted.

Outputs
  data/reference/brands.csv          master brand list (curated dimension)
  data/reference/brand_aliases.csv   semantic aliases rules can't derive (e.g. "Jamba Juice")
  data/raw/partner_feed/promotions_partner_feed.csv     source A: partner CSV, human-typed fields
  data/raw/crowdsourced/promotions_crowdsourced.json    source B: crowdsourced JSON Lines, nested + drift
  data/raw/store_locator/store_locations.csv            source C: store locations, coordinate defects

One folder per source, mirroring the Databricks landing volume: Auto Loader
watches a *directory*, and each source gets its own schema + checkpoint.
  data/expected/expectations.json          what a correct pipeline should produce

Sample data only: brand names are real, but offer terms are paraphrased and
illustrative, and store locations/addresses are synthetic.

Usage:  python scripts/generate_seed_data.py
"""

from __future__ import annotations

import csv
import json
import math
import random
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

SEED = 42
# A fixed "as of" date instead of date.today() so every run is byte-identical.
AS_OF = date(2026, 12, 1)

ROOT = Path(__file__).resolve().parents[1]
RAW = ROOT / "data" / "raw"
REF = ROOT / "data" / "reference"
EXPECTED = ROOT / "data" / "expected"

# ---------------------------------------------------------------------------
# Ground truth: brands and their birthday offers (illustrative terms)
#   window: ("day_of",) | ("range", days_before, days_after) | ("month_of",)
#   reach:  how many stores to generate; "local_dc" brands cluster in DC.
# ---------------------------------------------------------------------------
BRANDS = [
    # brand_id, name, category, offer title, reward_type, value_usd, membership, lead_days, window, min_age, max_age, purchase_req, stores, reach
    ("starbucks", "Starbucks", "coffee", "Free birthday drink or food item", "free_item", 7.00, True, 0, ("day_of",), None, None, False, 14, "national"),
    ("dunkin", "Dunkin'", "coffee", "Free birthday drink", "free_item", 4.50, True, 14, ("range", 3, 3), None, None, False, 10, "national"),
    ("panera", "Panera Bread", "bakery", "Free birthday pastry", "free_item", 4.00, True, 0, ("month_of",), None, None, False, 8, "national"),
    ("krispy_kreme", "Krispy Kreme", "bakery", "Free doughnut and drink on your birthday", "free_item", 4.00, True, 0, ("day_of",), None, None, False, 4, "national"),
    ("duck_donuts", "Duck Donuts", "bakery", "Free birthday doughnut", "free_item", 2.50, True, 0, ("range", 0, 7), None, None, False, 4, "national"),
    ("baskin_robbins", "Baskin-Robbins", "dessert", "Free birthday scoop", "free_item", 4.00, True, 0, ("range", 0, 7), None, None, False, 6, "national"),
    ("cold_stone", "Cold Stone Creamery", "dessert", "Buy-one-get-one birthday creation", "bogo", 6.00, True, 0, ("range", 7, 7), None, None, True, 5, "national"),
    ("insomnia_cookies", "Insomnia Cookies", "dessert", "Free birthday cookie", "free_item", 3.00, True, 0, ("day_of",), None, None, False, 4, "national"),
    ("auntie_annes", "Auntie Anne's", "fast_food", "Free birthday pretzel", "free_item", 4.50, True, 0, ("range", 0, 7), None, None, False, 5, "national"),
    ("chick_fil_a", "Chick-fil-A", "fast_food", "Free birthday treat in the app", "free_item", 3.50, True, 0, ("range", 0, 30), None, None, False, 10, "national"),
    ("firehouse_subs", "Firehouse Subs", "fast_food", "Free medium birthday sub", "free_item", 9.00, True, 0, ("range", 0, 7), None, None, False, 6, "national"),
    ("chipotle", "Chipotle Mexican Grill", "fast_casual", "Free birthday side", "free_item", 4.50, True, 0, ("range", 0, 7), None, None, False, 12, "national"),
    ("cava", "CAVA", "fast_casual", "Free birthday side or drink", "free_item", 4.00, True, 7, ("range", 0, 14), None, None, False, 10, "local_dc"),
    ("sweetgreen", "Sweetgreen", "fast_casual", "$5 off your birthday bowl", "discount_usd", 5.00, True, 0, ("range", 3, 3), None, None, True, 10, "local_dc"),
    ("and_pizza", "&pizza", "fast_casual", "Free birthday pizza", "free_item", 12.00, True, 7, ("day_of",), None, None, False, 8, "local_dc"),
    ("jamba", "Jamba", "fast_casual", "Free birthday smoothie", "free_item", 6.50, True, 0, ("range", 0, 7), None, None, False, 4, "national"),
    ("red_robin", "Red Robin", "restaurant", "Free birthday burger", "free_item", 14.00, True, 0, ("month_of",), None, None, False, 4, "national"),
    ("ihop", "IHOP", "restaurant", "Free birthday pancakes", "free_item", 7.00, True, 0, ("range", 0, 14), None, None, False, 5, "national"),
    ("dennys", "Denny's", "restaurant", "Birthday discount on a meal", "discount_pct", 6.00, True, 0, ("range", 7, 7), None, None, True, 3, "national"),
    ("bjs", "BJ's Restaurant & Brewhouse", "restaurant", "Free birthday dessert", "free_item", 7.50, True, 0, ("range", 0, 14), None, None, True, 3, "national"),
    ("dave_busters", "Dave & Buster's", "entertainment", "$10 birthday game play", "credit", 10.00, True, 0, ("range", 7, 7), 18, None, False, 2, "national"),
    ("amc", "AMC Theatres", "entertainment", "Free birthday popcorn", "free_item", 8.00, True, 0, ("month_of",), None, None, False, 5, "national"),
    ("build_a_bear", "Build-A-Bear Workshop", "entertainment", "Birthday bear discount", "discount_usd", 10.00, True, 0, ("month_of",), None, 12, True, 2, "national"),
    ("sephora", "Sephora", "beauty", "Free birthday gift", "gift", 15.00, True, 0, ("month_of",), None, None, False, 5, "national"),
    ("ulta", "Ulta Beauty", "beauty", "Free birthday gift", "gift", 10.00, True, 0, ("month_of",), None, None, False, 5, "national"),
    ("dsw", "DSW", "retail", "$5 birthday reward", "discount_usd", 5.00, True, 0, ("month_of",), None, None, True, 3, "national"),
    ("barnes_noble", "Barnes & Noble", "retail", "Free birthday cupcake for kids", "free_item", 4.00, True, 0, ("day_of",), None, 12, False, 3, "national"),
]

# Semantic aliases: old names / longer names that normalization rules can't derive.
# (Systematic noise like casing, "#1234", "- Bethesda" suffixes is handled by rules.)
SEMANTIC_ALIASES = {
    "starbucks": ["Starbucks Coffee"],
    "dunkin": ["Dunkin Donuts", "Dunkin' Donuts"],
    "jamba": ["Jamba Juice"],
    "chipotle": ["Chipotle"],
    "cold_stone": ["Coldstone", "Cold Stone"],
    "baskin_robbins": ["Baskin Robbins", "BR Ice Cream"],
    "and_pizza": ["and pizza", "AND PIZZA"],
    "bjs": ["BJ's Brewhouse", "BJs Restaurant"],
    "dave_busters": ["Dave and Busters", "D&B"],
    "amc": ["AMC"],
    "ulta": ["Ulta"],
    "build_a_bear": ["Build A Bear"],
}

# ---------------------------------------------------------------------------
# Geography: anchor neighborhoods in the DMV. Stores are scattered *around
# anchors* (not uniformly over a bounding box) so they land in commercial areas
# instead of the Potomac or Rock Creek Park. Montgomery County is weighted up.
# ---------------------------------------------------------------------------
ANCHORS = [
    # name, city, state, zip, lat, lon, weight, streets
    ("Bethesda", "Bethesda", "MD", "20814", 38.9807, -77.1003, 3.0, ["Wisconsin Ave", "Woodmont Ave", "Old Georgetown Rd", "Bethesda Ave"]),
    ("Silver Spring", "Silver Spring", "MD", "20910", 38.9907, -77.0261, 3.0, ["Georgia Ave", "Colesville Rd", "Ellsworth Dr", "Fenton St"]),
    ("Rockville", "Rockville", "MD", "20850", 39.0840, -77.1528, 3.0, ["Rockville Pike", "E Middle Ln", "Hungerford Dr", "Federal Plaza"]),
    ("Gaithersburg", "Gaithersburg", "MD", "20878", 39.1434, -77.2014, 2.5, ["Kentlands Blvd", "Washingtonian Blvd", "Quince Orchard Rd"]),
    ("Germantown", "Germantown", "MD", "20874", 39.1732, -77.2717, 1.5, ["Middlebrook Rd", "Century Blvd", "Germantown Rd"]),
    ("Wheaton", "Wheaton", "MD", "20902", 39.0398, -77.0552, 2.0, ["University Blvd W", "Veirs Mill Rd", "Georgia Ave"]),
    ("North Bethesda", "North Bethesda", "MD", "20852", 39.0480, -77.1190, 2.0, ["Rockville Pike", "Grand Park Ave", "Nicholson Ln"]),
    ("College Park", "College Park", "MD", "20740", 38.9897, -76.9378, 1.0, ["Baltimore Ave", "Knox Rd"]),
    ("Downtown DC", "Washington", "DC", "20005", 38.9007, -77.0339, 2.0, ["K St NW", "14th St NW", "F St NW", "Connecticut Ave NW"]),
    ("Georgetown", "Washington", "DC", "20007", 38.9055, -77.0631, 1.0, ["M St NW", "Wisconsin Ave NW"]),
    ("Navy Yard", "Washington", "DC", "20003", 38.8764, -77.0035, 1.0, ["M St SE", "4th St SE", "Half St SE"]),
    ("Columbia Heights", "Washington", "DC", "20010", 38.9284, -77.0326, 1.0, ["14th St NW", "Irving St NW"]),
    ("Clarendon", "Arlington", "VA", "22201", 38.8868, -77.0951, 1.5, ["Wilson Blvd", "Clarendon Blvd"]),
    ("Crystal City", "Arlington", "VA", "22202", 38.8574, -77.0505, 1.0, ["Crystal Dr", "S Eads St"]),
    ("Old Town", "Alexandria", "VA", "22314", 38.8048, -77.0469, 1.0, ["King St", "Washington St"]),
    ("Tysons", "Tysons", "VA", "22102", 38.9187, -77.2311, 1.5, ["Chain Bridge Rd", "Leesburg Pike", "International Dr"]),
    ("Fairfax", "Fairfax", "VA", "22030", 38.8462, -77.3064, 1.0, ["Main St", "Lee Hwy", "Fair Lakes Pkwy"]),
    ("Reston", "Reston", "VA", "20190", 38.9586, -77.3570, 1.0, ["Market St", "Reston Pkwy", "Sunrise Valley Dr"]),
]
DC_ANCHORS = {"Downtown DC", "Georgetown", "Navy Yard", "Columbia Heights", "Clarendon"}
STATE_SPELLINGS = {"MD": ["MD", "Maryland", "md", "MD "], "DC": ["DC", "D.C.", "Washington DC"], "VA": ["VA", "Virginia", "va"]}
JITTER_KM = 1.2  # std-dev of store scatter around an anchor


def km_to_deg(lat: float, d_north_km: float, d_east_km: float) -> tuple[float, float]:
    """Convert a km offset to degrees. Longitude degrees shrink with cos(latitude)."""
    dlat = d_north_km / 111.0
    dlon = d_east_km / (111.0 * math.cos(math.radians(lat)))
    return dlat, dlon


# ---------------------------------------------------------------------------
# Messy renderers: one per kind of field, mimicking how humans type things
# ---------------------------------------------------------------------------
def messy_brand(rng: random.Random, name: str, brand_id: str, city: str | None = None, store_no: int | None = None) -> str:
    candidates = [name, name.upper(), name.lower(), f"  {name}  ", *SEMANTIC_ALIASES.get(brand_id, [])]
    if store_no is not None:   # store listings often carry a store number or neighborhood
        candidates += [f"{name} #{store_no}", f"{name} - {city}"]
    return rng.choice(candidates)


def messy_money(rng: random.Random, v: float) -> str:
    return rng.choice([f"${v:.2f}", f"{v:.2f}", f"${v:g}", f"{v:g} USD", f"~${v:g}", f"USD {v:.2f}"])


def messy_bool(rng: random.Random, b: bool) -> str:
    return rng.choice(["Yes", "Y", "TRUE", "y", "yes"] if b else ["No", "N", "FALSE", "n", ""])


def messy_window(rng: random.Random, w: tuple) -> str:
    if w[0] == "day_of":
        return rng.choice(["Birthday only", "Day of birthday", "On your birthday"])
    if w[0] == "month_of":
        return rng.choice(["Birthday month", "Entire birthday month", "Any day in your birthday month"])
    before, after = w[1], w[2]
    if before == after:
        return rng.choice([f"{before} days before/after", f"Within {before} days of birthday", f"+/- {before} days"])
    if before == 0:
        return rng.choice([f"Up to {after} days after", f"Birthday + {after} days", f"Valid {after} days from birthday"])
    return f"{before} days before to {after} days after"


def messy_age(rng: random.Random, min_age, max_age) -> str:
    if min_age:
        return rng.choice([f"{min_age}+", f"Ages {min_age}+", f"Must be {min_age} or older"])
    if max_age:
        return rng.choice([f"{max_age} and under", f"Kids {max_age} & under", f"Ages 0-{max_age}"])
    return ""


def messy_date(rng: random.Random, d: date) -> str:
    return rng.choice([d.isoformat(), d.strftime("%m/%d/%Y"), d.strftime("%b %d, %Y").replace(" 0", " ")])


CATEGORY_SPELLINGS = {
    "coffee": ["Coffee & Tea", "coffee", "Coffee Shop"],
    "bakery": ["Bakery", "Bakery/Cafe", "bakery & donuts"],
    "dessert": ["Desserts", "Ice Cream & Sweets", "dessert"],
    "fast_food": ["Fast Food", "Quick Service", "fast food"],
    "fast_casual": ["Fast Casual", "Restaurant - Fast Casual", "fast-casual"],
    "restaurant": ["Restaurant - Casual Dining", "Casual Dining", "Restaurants"],
    "entertainment": ["Entertainment", "Fun & Games", "Movies/Entertainment"],
    "beauty": ["Beauty", "Cosmetics", "Beauty & Personal Care"],
    "retail": ["Retail", "Shopping", "Retail - Specialty"],
}


# ---------------------------------------------------------------------------
# Source A: partner CSV feed (flat, human-typed, some duplicates)
# ---------------------------------------------------------------------------
def build_partner_feed(rng: random.Random, defects: dict) -> tuple[list[dict], set[str]]:
    rows = []
    in_feed = [b for b in BRANDS if rng.random() < 0.8]  # partner covers ~80% of brands
    for b in in_feed:
        (bid, name, cat, title, rtype, value, member, lead, window, min_age, max_age, purchase, *_rest) = b
        rows.append({
            "Brand": messy_brand(rng, name, bid),
            "Offer Title": title,
            "Category": rng.choice(CATEGORY_SPELLINGS[cat]),
            "Reward Type": rtype.replace("_", " ").title(),
            "Est. Value": messy_money(rng, value),
            "Membership Required": messy_bool(rng, member),
            "Signup Lead (days)": str(lead) if lead else rng.choice(["0", "", "none"]),
            "Redemption Window": messy_window(rng, window),
            "Age Restriction": messy_age(rng, min_age, max_age),
            "Purchase Required": messy_bool(rng, purchase),
            "Last Updated": messy_date(rng, AS_OF - timedelta(days=rng.randint(5, 120))),
        })
    # Defect: exact duplicate rows (feed re-sent the same record)
    for r in rng.sample(rows, 3):
        rows.append(dict(r))
    defects["partner_exact_duplicates"] = 3
    rng.shuffle(rows)
    return rows, {b[0] for b in in_feed}


# ---------------------------------------------------------------------------
# Source B: crowdsourced JSON (nested, structured window, schema drift, spam)
# ---------------------------------------------------------------------------
def build_crowdsourced(rng: random.Random, defects: dict) -> tuple[list[dict], set[str]]:
    recs = []
    in_src = [b for b in BRANDS if rng.random() < 0.65]
    for i, b in enumerate(in_src, start=1):
        (bid, name, cat, title, rtype, value, member, lead, window, min_age, max_age, purchase, *_rest) = b
        if window[0] == "day_of":
            win = {"type": "day"}
        elif window[0] == "month_of":
            win = {"type": "month"}
        else:
            win = {"type": "days_around", "before": window[1], "after": window[2]}
        # Crowd values are noisier: sometimes a bit off from the official value
        crowd_value = value if rng.random() < 0.7 else round(value * rng.choice([0.8, 1.1, 1.25]), 2)
        rec = {
            "id": f"cs_{i:04d}",
            "merchant": rng.choice([name.lower(), name, *SEMANTIC_ALIASES.get(bid, [])]),
            "deal_text": title.lower() if rng.random() < 0.5 else title,
            "tags": [cat, rtype],
            "value_cents": int(round(crowd_value * 100)),
            "eligibility": {
                "membership": f"{name} Rewards" if member else None,
                "join_days_before": lead,
                "min_age": min_age,
                "max_age": max_age,
            },
            "window": win,
            "purchase_required": purchase,
            "submitted_at": (datetime(2026, 6, 1, tzinfo=timezone.utc) + timedelta(minutes=rng.randint(0, 250_000))).isoformat().replace("+00:00", "Z"),
            "upvotes": rng.randint(0, 120),
        }
        recs.append(rec)

    # Defect: schema drift - value arrives as a dollar *string* under a new key
    for rec in rng.sample(recs, 2):
        rec["value_usd"] = f"{rec.pop('value_cents') / 100:.2f}"
    defects["crowd_schema_drift_value_usd"] = 2

    # Defect: spam / junk submissions that must be quarantined
    recs.append({"id": "cs_9001", "merchant": "asdf", "deal_text": "FREE MONEY!!! click here", "tags": [], "value_cents": None,
                 "eligibility": {}, "window": {}, "purchase_required": None, "submitted_at": "2026-11-02T03:14:00Z", "upvotes": 0})
    recs.append({"id": "cs_9002", "merchant": "Joe's Pizza Shack", "deal_text": "free slice on bday", "tags": ["restaurant"],
                 "value_cents": 300, "eligibility": {"membership": None, "join_days_before": 0}, "window": {"type": "day"},
                 "purchase_required": False, "submitted_at": "2026-10-11T18:00:00Z", "upvotes": 2})
    defects["crowd_unknown_brand"] = 2  # 'asdf' and an unlisted local shop
    rng.shuffle(recs)
    return recs, {b[0] for b in in_src}


# ---------------------------------------------------------------------------
# Source C: store locations (coordinate defects, near-duplicates)
# ---------------------------------------------------------------------------
def build_locations(rng: random.Random, defects: dict) -> tuple[list[dict], int]:
    weights = [a[6] for a in ANCHORS]
    rows, store_seq = [], 1000
    for b in BRANDS:
        bid, name, reach, n_stores = b[0], b[1], b[13], b[12]
        for _ in range(n_stores):
            if reach == "local_dc" and rng.random() < 0.6:
                anchor = rng.choice([a for a in ANCHORS if a[0] in DC_ANCHORS])
            else:
                anchor = rng.choices(ANCHORS, weights=weights)[0]
            _aname, city, state, zipc, alat, alon, _w, streets = anchor
            dlat, dlon = km_to_deg(alat, rng.gauss(0, JITTER_KM), rng.gauss(0, JITTER_KM))
            store_seq += 1
            rows.append({
                "store_id": f"{bid[:3].upper()}-{store_seq}",
                "brand_name": messy_brand(rng, name, bid, city, store_seq),
                "address": f"{rng.randint(100, 12999)} {rng.choice(streets)}",
                "city": city if rng.random() < 0.85 else city.upper(),
                "state": rng.choice(STATE_SPELLINGS[state]),
                "zip": zipc if rng.random() < 0.7 else f"{zipc}-{rng.randint(1000, 9999)}",
                "latitude": f"{alat + dlat:.6f}",
                "longitude": f"{alon + dlon:.6f}",
            })
    clean_count = len(rows)

    # Defects -- each injected into distinct, randomly chosen clean rows
    victims = rng.sample(range(clean_count), 20)
    for idx in victims[0:5]:                      # missing coordinates
        rows[idx]["latitude"] = rng.choice(["", "NULL", "n/a"])
    for idx in victims[5:8]:                      # null island (0,0)
        rows[idx]["latitude"], rows[idx]["longitude"] = "0", "0"
    for idx in victims[8:12]:                     # lat/lon swapped (recoverable!)
        rows[idx]["latitude"], rows[idx]["longitude"] = rows[idx]["longitude"], rows[idx]["latitude"]
    for idx in victims[12:14]:                    # valid coords, but outside the DMV
        rows[idx]["latitude"], rows[idx]["longitude"] = "40.758000", "-73.985500"   # Times Square
    defects.update({"loc_missing_coords": 5, "loc_null_island": 3, "loc_swapped_latlon": 4, "loc_out_of_area": 2})

    # Near-duplicates: same store re-listed with different casing + rounded coords
    for idx in victims[14:18]:
        dup = dict(rows[idx])
        dup["brand_name"] = dup["brand_name"].upper()
        dup["latitude"] = f"{float(dup['latitude']):.4f}"
        dup["longitude"] = f"{float(dup['longitude']):.4f}"
        rows.append(dup)
    defects["loc_near_duplicates"] = 4

    # Unknown brand (not in master list) -> quarantine for a human to map
    rows.append({"store_id": "UNK-1", "brand_name": "Joe's Pizza Shack", "address": "8001 Georgia Ave", "city": "Silver Spring",
                 "state": "MD", "zip": "20910", "latitude": "38.985100", "longitude": "-77.026900"})
    defects["loc_unknown_brand"] = 1

    rng.shuffle(rows)
    return rows, clean_count


def write_csv(path: Path, rows: list[dict]) -> None:
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)


def main() -> None:
    rng = random.Random(SEED)
    for d in (RAW / "partner_feed", RAW / "crowdsourced", RAW / "store_locator", REF, EXPECTED):
        d.mkdir(parents=True, exist_ok=True)
    defects: dict[str, int] = {}

    write_csv(REF / "brands.csv", [{"brand_id": b[0], "brand_name": b[1], "category": b[2]} for b in BRANDS])
    write_csv(REF / "brand_aliases.csv", [{"alias": a, "brand_id": bid} for bid, aliases in SEMANTIC_ALIASES.items() for a in aliases])

    partner, partner_ids = build_partner_feed(rng, defects)
    write_csv(RAW / "partner_feed" / "promotions_partner_feed.csv", partner)

    crowd, crowd_ids = build_crowdsourced(rng, defects)
    (RAW / "crowdsourced" / "promotions_crowdsourced.json").write_text("\n".join(json.dumps(r) for r in crowd) + "\n", encoding="utf-8")

    locations, clean_locations = build_locations(rng, defects)
    write_csv(RAW / "store_locator" / "store_locations.csv", locations)

    unrecoverable = defects["loc_missing_coords"] + defects["loc_null_island"] + defects["loc_out_of_area"]
    expectations = {
        "as_of": AS_OF.isoformat(),
        "seed": SEED,
        "brands_in_master": len(BRANDS),
        "raw_counts": {"partner_rows": len(partner), "crowd_records": len(crowd), "location_rows": len(locations)},
        "defects_injected": defects,
        "silver_expected": {
            # swapped lat/lon are fixable; missing / null-island / out-of-area are not
            "valid_locations": clean_locations - unrecoverable,
            "quarantined_locations": unrecoverable + defects["loc_unknown_brand"],
            "quarantined_crowd_offers": defects["crowd_unknown_brand"],
            # one birthday offer per brand after cross-source dedupe
            "distinct_offers": len(partner_ids | crowd_ids),
            "offers_in_both_sources": len(partner_ids & crowd_ids),
        },
        "brands_without_offers": sorted({b[0] for b in BRANDS} - partner_ids - crowd_ids),
    }
    (EXPECTED / "expectations.json").write_text(json.dumps(expectations, indent=2) + "\n", encoding="utf-8")

    print(json.dumps(expectations, indent=2))


if __name__ == "__main__":
    main()
