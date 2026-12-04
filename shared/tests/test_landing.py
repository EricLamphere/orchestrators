from __future__ import annotations

from datetime import date
from pathlib import Path

import pyarrow.parquet as pq

from retail_pipeline import landing
from retail_pipeline.datasets import get_dataset


def test_write_batch_creates_parquet_and_marker(tmp_path: Path, day: date) -> None:
    ds = get_dataset("sales")
    path = landing.write_batch(tmp_path, ds.name, day, ds.generator(day), ds.schema)
    assert path == landing.data_path(tmp_path, "sales", day)
    assert pq.read_table(path).num_rows == len(ds.generator(day))
    assert landing.is_complete(tmp_path, "sales", day)


def test_write_empty_batch_keeps_schema(tmp_path: Path, day: date) -> None:
    ds = get_dataset("sales")
    path = landing.write_batch(tmp_path, ds.name, day, [], ds.schema)
    assert pq.read_table(path).schema.names == ds.schema.names


def test_list_partitions_only_returns_complete(tmp_path: Path) -> None:
    ds = get_dataset("products")
    for d in (date(2026, 11, 2), date(2026, 11, 1)):
        landing.write_batch(tmp_path, ds.name, d, ds.generator(d), ds.schema)
    landing.partition_dir(tmp_path, ds.name, date(2026, 11, 3)).mkdir(parents=True)  # incomplete
    assert landing.list_partitions(tmp_path, ds.name) == (date(2026, 11, 1), date(2026, 11, 2))
    assert landing.list_partitions(tmp_path, "missing") == ()
