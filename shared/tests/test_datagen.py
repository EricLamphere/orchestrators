from __future__ import annotations

from datetime import date

import pyarrow as pa
import pytest

from retail_pipeline import datagen
from retail_pipeline.datasets import DATASETS, UnknownDatasetError, get_dataset
from retail_pipeline.reference import STORES, active_products, reference_customers


@pytest.mark.parametrize("name", list(DATASETS))
def test_generators_are_deterministic(name: str, day: date) -> None:
    gen = DATASETS[name].generator
    assert [dict(r) for r in gen(day)] == [dict(r) for r in gen(day)]


@pytest.mark.parametrize("name", list(DATASETS))
def test_rows_match_schema(name: str, day: date) -> None:
    ds = DATASETS[name]
    table = pa.Table.from_pylist([dict(r) for r in ds.generator(day)], schema=ds.schema)
    assert table.num_rows > 0


def test_different_days_differ() -> None:
    a = datagen.generate_sales(date(2026, 11, 1))
    b = datagen.generate_sales(date(2026, 11, 2))
    assert {r["order_id"] for r in a}.isdisjoint({r["order_id"] for r in b})


def test_sales_reference_known_customers_and_products(day: date) -> None:
    customers = {c["customer_id"] for c in datagen.generate_customers(day)}
    products = {p["product_id"] for p in active_products()}
    for row in datagen.generate_sales(day):
        assert row["customer_id"] in customers
        assert row["product_id"] in products
        assert row["store_id"] in STORES
        assert 0 <= row["discount_cents"] <= row["unit_price_cents"] * row["quantity"]


def test_customers_grow_over_time() -> None:
    early = datagen.generate_customers(date(2026, 2, 1))
    later = datagen.generate_customers(date(2026, 3, 1))
    assert len(reference_customers()) < len(early) < len(later)
    assert len({c["customer_id"] for c in later}) == len(later)


def test_customers_before_epoch_are_reference_only() -> None:
    assert datagen.generate_customers(date(2025, 6, 1)) == reference_customers()


def test_inventory_covers_every_store_and_product(day: date) -> None:
    rows = datagen.generate_inventory_snapshots(day)
    assert len(rows) == len(STORES) * len(active_products())
    assert all(r["on_hand_units"] >= 0 and r["safety_stock"] < r["reorder_point"] for r in rows)


def test_weekend_volume_boost_is_applied() -> None:
    saturdays = [date(2026, 11, d) for d in (7, 14, 21, 28)]
    tuesdays = [date(2026, 11, d) for d in (3, 10, 17, 24)]
    avg = lambda days: sum(len(datagen.generate_sales(d)) for d in days) / len(days)  # noqa: E731
    assert avg(saturdays) > avg(tuesdays)


def test_unknown_dataset() -> None:
    with pytest.raises(UnknownDatasetError):
        get_dataset("nope")
