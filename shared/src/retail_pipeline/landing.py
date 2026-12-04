"""The landing zone: Hive-style partitioned Parquet files on local disk.

    landing/<dataset>/dt=YYYY-MM-DD/data.parquet
    landing/<dataset>/dt=YYYY-MM-DD/_SUCCESS

The `_SUCCESS` marker is written last, so a reader that sees it knows the
partition is complete. Sensors in the orchestrators look for this file.
"""

from __future__ import annotations

import os
from collections.abc import Iterable
from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from retail_pipeline.reference import Row

DATA_FILE = "data.parquet"
SUCCESS_MARKER = "_SUCCESS"


def partition_dir(landing_dir: Path, dataset: str, day: date) -> Path:
    return landing_dir / dataset / f"dt={day.isoformat()}"


def data_path(landing_dir: Path, dataset: str, day: date) -> Path:
    return partition_dir(landing_dir, dataset, day) / DATA_FILE


def write_batch(landing_dir: Path, dataset: str, day: date, rows: Iterable[Row], schema: pa.Schema) -> Path:
    """Write rows atomically and mark the partition complete. Returns the Parquet path."""
    target_dir = partition_dir(landing_dir, dataset, day)
    target_dir.mkdir(parents=True, exist_ok=True)
    marker = target_dir / SUCCESS_MARKER
    marker.unlink(missing_ok=True)

    table = pa.Table.from_pylist([dict(r) for r in rows], schema=schema)
    final_path = target_dir / DATA_FILE
    tmp_path = target_dir / f".{DATA_FILE}.tmp"
    pq.write_table(table, tmp_path)
    os.replace(tmp_path, final_path)  # atomic on POSIX
    marker.touch()
    return final_path


def is_complete(landing_dir: Path, dataset: str, day: date) -> bool:
    return (partition_dir(landing_dir, dataset, day) / SUCCESS_MARKER).exists()


def list_partitions(landing_dir: Path, dataset: str) -> tuple[date, ...]:
    root = landing_dir / dataset
    if not root.exists():
        return ()
    days = (
        date.fromisoformat(p.name.removeprefix("dt="))
        for p in root.iterdir()
        if p.is_dir() and p.name.startswith("dt=") and (p / SUCCESS_MARKER).exists()
    )
    return tuple(sorted(days))
