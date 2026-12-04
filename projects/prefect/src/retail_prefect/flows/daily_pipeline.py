"""The core pipeline: extract -> load -> quality checks -> dbt build.

Read top to bottom, the flow is just Python. Prefect adds retries, mapping,
state tracking and observability around ordinary function calls.
"""

from __future__ import annotations

from datetime import date

from prefect import flow, task, unmapped
from prefect.artifacts import create_table_artifact
from prefect.tasks import exponential_backoff
from retail_pipeline import pipeline, quality, warehouse
from retail_pipeline.datasets import DATASET_NAMES
from retail_pipeline.pipeline import ExtractResult, LoadResult

from retail_prefect.common import default_batch_date, duckdb_slot, emit_gold_updated, settings
from retail_prefect.dbt import run_dbt
from retail_prefect.hooks import write_failure_alert


@task(
    retries=3,
    retry_delay_seconds=exponential_backoff(backoff_factor=2),
    retry_jitter_factor=0.5,
    task_run_name="extract-{dataset}-{day}",
)
def extract_dataset(dataset: str, day: date) -> ExtractResult:
    """Retries absorb flaky sources. Try `RETAIL_FAILURE_RATE=0.5 task run`."""
    return pipeline.extract(dataset, day, settings())


@task(task_run_name="load-{extracted.dataset}")
def load_dataset(extracted: ExtractResult) -> LoadResult:
    with duckdb_slot():
        return pipeline.load(extracted.dataset, extracted.day, settings())


@task
def check_raw_layer(day: date) -> tuple[quality.CheckResult, ...]:
    # Even read-only opens fail while another *process* writes, so take the slot.
    with duckdb_slot(), warehouse.connect(settings().duckdb_path, read_only=True) as con:
        results = quality.all_raw_checks(con, day)
    create_table_artifact(
        key="raw-quality-checks",
        table=[{"check": r.name, "passed": r.passed, "detail": r.detail} for r in results],
        description=f"Raw-layer checks for {day}",
    )
    return quality.raise_on_failure(results)


@flow(name="retail-daily-pipeline", on_failure=[write_failure_alert], log_prints=True)
def daily_pipeline(batch_date: date | None = None, run_dbt_build: bool = True) -> list[LoadResult]:
    day = default_batch_date(batch_date)

    # .map() fans out one task run per dataset; they run concurrently.
    extracted = extract_dataset.map(DATASET_NAMES, unmapped(day))
    # Passing the extract futures in creates the dependency automatically:
    # each load starts as soon as *its own* extract finishes.
    loaded = load_dataset.map(extracted)
    results = loaded.result()

    check_raw_layer(day)
    if run_dbt_build:
        run_dbt(["build"])
        # Only announce new gold data when dbt actually ran (backfill subflows skip it).
        emit_gold_updated(day)
    print(f"Loaded {sum(r.rows for r in results)} rows across {len(results)} datasets for {day}")
    return results
