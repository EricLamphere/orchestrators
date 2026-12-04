"""Deterministic fake data for one business day.

Every generator is a pure function of the date: calling it twice with the same
date returns identical rows. That is what makes the downstream loads
*idempotent* and backfills safe to re-run, which is a core orchestration idea.
"""

from __future__ import annotations

import random
from datetime import date, datetime, time, timedelta
from functools import cache
from types import MappingProxyType

from retail_pipeline.reference import STORES, Row, active_products, reference_customers, reference_products

SIGNUP_EPOCH = date(2026, 1, 1)
TS_FORMAT = "%Y-%m-%d %H:%M:%S"

_FIRST_NAMES = ("Ava", "Liam", "Mia", "Noah", "Zoe", "Ethan", "Ivy", "Lucas", "Nora", "Owen", "Ruby", "Eli")
_LAST_NAMES = ("Nguyen", "Patel", "Garcia", "Smith", "Kim", "Lopez", "Brown", "Chen", "Davis", "Silva")
_COUNTRIES = (("US", 60), ("CA", 15), ("UK", 12), ("MX", 8), ("AU", 5))
_TIERS = (("bronze", 55), ("silver", 28), ("gold", 13), ("platinum", 4))
_CHANNELS = (("web", 45), ("mobile", 35), ("store", 20))
_STORE_WEIGHTS = (45, 35, 20)
_TRAFFIC = (
    (("google", "organic", None), 30),
    (("google", "cpc", "brand_search"), 15),
    (("facebook", "social", None), 8),
    (("instagram", "social", "winter_promo"), 10),
    (("newsletter", "email", "weekly_digest"), 12),
    (("direct", "none", None), 18),
    (("partner_site", "referral", None), 7),
)
_DEVICES = (("desktop", 45), ("mobile", 45), ("tablet", 10))


def _rng(dataset: str, day: date) -> random.Random:
    # String seeds are hashed with SHA-512 by `random`, so this is stable across runs.
    return random.Random(f"{dataset}:{day.isoformat()}")


def _pick(rng: random.Random, weighted: tuple[tuple[object, int], ...]) -> object:
    values, weights = zip(*weighted)
    return rng.choices(values, weights=weights, k=1)[0]


def _ts(day: date, rng: random.Random) -> str:
    moment = datetime.combine(day, time()) + timedelta(seconds=rng.randint(0, 86_399))
    return moment.strftime(TS_FORMAT)


def _volume(rng: random.Random, day: date, low: int, high: int) -> int:
    weekend_boost = 1.3 if day.weekday() >= 5 else 1.0
    return int(rng.randint(low, high) * weekend_boost)


def generate_products(day: date) -> tuple[Row, ...]:
    """Products are a slowly-changing dimension; here they are simply the reference list."""
    del day  # same catalog every day, but keep the uniform generator signature
    return reference_products()


def _signups_for(day: date) -> tuple[Row, ...]:
    rng = _rng("signups", day)
    rows = []
    for i in range(rng.randint(1, 4)):
        first, last = rng.choice(_FIRST_NAMES), rng.choice(_LAST_NAMES)
        email = f"{first}.{last}.{day:%Y%m%d}{i:02d}@example.com"  # unique, like real signups
        # Roughly 1 in 5 emails arrive messy, which the bronze `normalize_email` macro cleans up.
        if rng.random() < 0.2:
            email = f" {email.title()} "
        rows.append(
            MappingProxyType(
                {
                    "customer_id": f"CUST-{day:%Y%m%d}-{i:02d}",
                    "first_name": first,
                    "last_name": last,
                    "email": email,
                    "signup_date": day.isoformat(),
                    "country": _pick(rng, _COUNTRIES),
                    "loyalty_tier": _pick(rng, _TIERS),
                }
            )
        )
    return tuple(rows)


@cache
def generate_customers(day: date) -> tuple[Row, ...]:
    """All customers known as of `day`: the reference list plus every daily signup since the epoch."""
    signups: list[Row] = []
    current = SIGNUP_EPOCH
    while current <= day:
        signups.extend(_signups_for(current))
        current += timedelta(days=1)
    return reference_customers() + tuple(signups)


def generate_sales(day: date) -> tuple[Row, ...]:
    rng = _rng("sales", day)
    customers = generate_customers(day)
    products = active_products()
    rows = []
    for i in range(_volume(rng, day, 15, 35)):
        product = rng.choice(products)
        quantity = rng.choices((1, 2, 3, 4), weights=(60, 25, 10, 5), k=1)[0]
        price = int(product["list_price_cents"])
        discount_pct = rng.choice((0, 0, 0, 5, 10, 15, 20))
        rows.append(
            MappingProxyType(
                {
                    "order_id": f"ORD-{day:%Y%m%d}-{i:04d}",
                    "customer_id": rng.choice(customers)["customer_id"],
                    "product_id": product["product_id"],
                    "order_ts": _ts(day, rng),
                    "quantity": quantity,
                    "unit_price_cents": price,
                    "discount_cents": price * quantity * discount_pct // 100,
                    "channel": _pick(rng, _CHANNELS),
                    "store_id": rng.choices(STORES, weights=_STORE_WEIGHTS, k=1)[0],
                }
            )
        )
    return tuple(rows)


def generate_ga_sessions(day: date) -> tuple[Row, ...]:
    rng = _rng("ga_sessions", day)
    customers = generate_customers(day)
    rows = []
    for i in range(_volume(rng, day, 60, 120)):
        source, medium, campaign = _pick(rng, _TRAFFIC)
        page_views = rng.randint(1, 12)
        rows.append(
            MappingProxyType(
                {
                    "session_id": f"SES-{day:%Y%m%d}-{i:05d}",
                    "customer_id": None if rng.random() < 0.35 else rng.choice(customers)["customer_id"],
                    "session_start_ts": _ts(day, rng),
                    "source": source,
                    "medium": medium,
                    "campaign": campaign,
                    "device_category": _pick(rng, _DEVICES),
                    "page_views": page_views,
                    "session_duration_sec": page_views * rng.randint(10, 90),
                    "converted": "true" if page_views > 2 and rng.random() < 0.15 else "false",
                }
            )
        )
    return tuple(rows)


def _inventory_row(day: date, store: str, product: Row) -> Row:
    # Per (store, product) constants come from a stable RNG so they never change day to day.
    profile = random.Random(f"inventory-profile:{store}:{product['product_id']}")
    capacity = profile.randint(150, 400)
    cycle_days = profile.randint(10, 21)
    burn = capacity / cycle_days
    day_in_cycle = (day.toordinal() + profile.randint(0, cycle_days)) % cycle_days
    noise = _rng(f"inventory:{store}:{product['product_id']}", day).randint(-5, 5)
    return MappingProxyType(
        {
            "snapshot_date": day.isoformat(),
            "store_id": store,
            "product_id": product["product_id"],
            "on_hand_units": max(0, int(capacity - burn * day_in_cycle) + noise),
            "reorder_point": int(capacity * 0.2),
            "safety_stock": int(capacity * 0.07),
        }
    )


def generate_inventory_snapshots(day: date) -> tuple[Row, ...]:
    return tuple(_inventory_row(day, store, product) for store in STORES for product in active_products())
