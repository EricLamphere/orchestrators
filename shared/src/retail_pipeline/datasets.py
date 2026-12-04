"""Registry of every dataset the pipeline extracts and loads.

Adding a new dataset means: write a generator in datagen.py, an Arrow schema in
schemas.py, a dbt source entry, and one `Dataset(...)` line below. All three
orchestrators read this registry, so they pick the new dataset up automatically.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import date
from enum import StrEnum
from types import MappingProxyType

import pyarrow as pa

from retail_pipeline import datagen, schemas
from retail_pipeline.reference import Row


class LoadStrategy(StrEnum):
    """How a batch is merged into its raw table."""

    PARTITION = "partition"  # replace all rows for the batch date (facts)
    UPSERT = "upsert"  # replace rows that share a key, keep the rest (dimensions)


@dataclass(frozen=True)
class Dataset:
    name: str
    table: str
    strategy: LoadStrategy
    key_columns: tuple[str, ...]
    schema: pa.Schema
    generator: Callable[[date], tuple[Row, ...]]


DATASETS: MappingProxyType[str, Dataset] = MappingProxyType(
    {
        d.name: d
        for d in (
            Dataset("products", "raw_products", LoadStrategy.UPSERT, ("product_id",), schemas.PRODUCTS, datagen.generate_products),
            Dataset("customers", "raw_customers", LoadStrategy.UPSERT, ("customer_id",), schemas.CUSTOMERS, datagen.generate_customers),
            Dataset("sales", "raw_sales", LoadStrategy.PARTITION, ("order_id",), schemas.SALES, datagen.generate_sales),
            Dataset("ga_sessions", "raw_ga_sessions", LoadStrategy.PARTITION, ("session_id",), schemas.GA_SESSIONS, datagen.generate_ga_sessions),
            Dataset(
                "inventory_snapshots",
                "raw_inventory_snapshots",
                LoadStrategy.PARTITION,
                ("snapshot_date", "store_id", "product_id"),
                schemas.INVENTORY_SNAPSHOTS,
                datagen.generate_inventory_snapshots,
            ),
        )
    }
)

DATASET_NAMES: tuple[str, ...] = tuple(DATASETS)


class UnknownDatasetError(KeyError):
    pass


def get_dataset(name: str) -> Dataset:
    try:
        return DATASETS[name]
    except KeyError as exc:
        raise UnknownDatasetError(f"Unknown dataset {name!r}; expected one of {', '.join(DATASET_NAMES)}") from exc
