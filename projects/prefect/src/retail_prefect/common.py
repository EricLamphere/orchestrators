"""Helpers shared by the Prefect flows."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, date, datetime, timedelta

from prefect.concurrency.sync import concurrency
from prefect.events import emit_event
from retail_pipeline.config import Settings

# A Prefect *global concurrency limit* with 1 slot (created by `task start`).
# Every block that writes to DuckDB takes the slot first, because DuckDB only
# allows one writer process at a time and `prefect serve` runs flows in parallel.
DUCKDB_LIMIT = "duckdb"

# Custom event emitted after dbt rebuilds the gold marts. The KPI report
# deployment is triggered by it (see serve.py) and reads batch_date from it.
GOLD_UPDATED_EVENT = "retail.gold.updated"


def emit_gold_updated(batch_date: date) -> None:
    emit_event(
        event=GOLD_UPDATED_EVENT,
        resource={"prefect.resource.id": "retail.warehouse.gold", "prefect.resource.name": "retail gold marts"},
        payload={"batch_date": batch_date.isoformat()},
    )


def settings() -> Settings:
    return Settings.from_env().ensure_dirs()


def default_batch_date(batch_date: date | None) -> date:
    """Scheduled runs pass no date and process yesterday, like most daily batch jobs."""
    return batch_date or (datetime.now(UTC).date() - timedelta(days=1))


@contextmanager
def duckdb_slot() -> Iterator[None]:
    # strict=False: if the limit doesn't exist (e.g. in tests) this provides NO
    # cross-process protection. `task start` creates it. In-process threads are
    # still serialized by the lock in retail_pipeline.warehouse.
    with concurrency(DUCKDB_LIMIT, occupy=1, timeout_seconds=600, strict=False):
        yield
