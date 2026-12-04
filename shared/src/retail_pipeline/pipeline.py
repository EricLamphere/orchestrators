"""High-level steps that every orchestrator wraps.

Each orchestrator decides *when* and *in what order* these run, how they are
retried, and how their results are tracked. The steps themselves stay the same,
which keeps the comparison between tools honest.
"""

from __future__ import annotations

import logging
import random
from dataclasses import dataclass
from datetime import date
from pathlib import Path

from retail_pipeline import landing, warehouse
from retail_pipeline.config import Settings
from retail_pipeline.datasets import get_dataset

logger = logging.getLogger(__name__)


class SourceUnavailableError(RuntimeError):
    """Simulated transient failure of the upstream source system (see RETAIL_FAILURE_RATE)."""


class MissingLandingDataError(FileNotFoundError):
    """Raised when a load is attempted before the matching extract finished."""


@dataclass(frozen=True)
class ExtractResult:
    dataset: str
    day: date
    path: Path
    rows: int


@dataclass(frozen=True)
class LoadResult:
    dataset: str
    day: date
    rows: int
    table: str


def extract(dataset_name: str, day: date, settings: Settings, rng: random.Random | None = None) -> ExtractResult:
    """Pull one day of data from the (fake) source system into the landing zone."""
    dataset = get_dataset(dataset_name)
    roll = (rng or random.Random()).random()
    if roll < settings.failure_rate:
        raise SourceUnavailableError(f"Source for {dataset_name} timed out (simulated, rate={settings.failure_rate})")
    rows = dataset.generator(day)
    path = landing.write_batch(settings.landing_dir, dataset.name, day, rows, dataset.schema)
    logger.info("Extracted %d %s rows for %s to %s", len(rows), dataset.name, day, path)
    return ExtractResult(dataset=dataset.name, day=day, path=path, rows=len(rows))


def load(dataset_name: str, day: date, settings: Settings) -> LoadResult:
    """Merge one landed partition into the DuckDB raw table."""
    dataset = get_dataset(dataset_name)
    if not landing.is_complete(settings.landing_dir, dataset.name, day):
        raise MissingLandingDataError(f"Landing partition for {dataset.name} on {day} is missing or incomplete")
    path = landing.data_path(settings.landing_dir, dataset.name, day)
    with warehouse.connect(settings.duckdb_path) as con:
        rows = warehouse.load_batch(con, dataset, day, path)
    return LoadResult(dataset=dataset.name, day=day, rows=rows, table=dataset.table)


def extract_and_load(dataset_name: str, day: date, settings: Settings) -> LoadResult:
    extract(dataset_name, day, settings)
    return load(dataset_name, day, settings)
