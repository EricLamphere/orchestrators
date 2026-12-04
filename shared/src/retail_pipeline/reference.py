"""Static reference data copied from the original duckdb_dbt seed CSVs."""

from __future__ import annotations

import csv
from functools import cache
from importlib import resources
from types import MappingProxyType
from typing import Mapping

Row = Mapping[str, object]

_INT_COLUMNS = frozenset({"list_price_cents", "cost_cents"})
STORES: tuple[str, ...] = ("STORE-01", "STORE-02", "STORE-03")


def _read_csv(filename: str) -> tuple[Row, ...]:
    text = resources.files("retail_pipeline.seed_data").joinpath(filename).read_text()
    rows = []
    for raw in csv.DictReader(text.splitlines()):
        row = {k: (int(v) if k in _INT_COLUMNS else v) for k, v in raw.items()}
        rows.append(MappingProxyType(row))
    return tuple(rows)


@cache
def reference_customers() -> tuple[Row, ...]:
    return _read_csv("raw_customers.csv")


@cache
def reference_products() -> tuple[Row, ...]:
    return _read_csv("raw_products.csv")


@cache
def active_products() -> tuple[Row, ...]:
    return tuple(p for p in reference_products() if p["is_active"] == "true")
