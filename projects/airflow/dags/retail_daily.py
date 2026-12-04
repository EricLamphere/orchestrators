"""
### retail_daily

The core pipeline, one DAG run per business day:

`extract` (mapped per dataset) → `landing_complete` (sensor) → `load` (mapped)
→ `check_raw` → `dbt` (Cosmos task group, one task per model) → `check_gold`

Things to notice:

* **CronDataIntervalTimetable**: the run for 2026-11-01 starts *after* that day
  ends, and `ds` / `data_interval_start` is the day being processed.
* **catchup=True**: unpausing the DAG creates a run for every missed day since
  `start_date`. That is Airflow's built-in backfill behaviour.
* **Dynamic task mapping**: `.expand()` creates one task instance per dataset.
* **Pools**: DuckDB-writing tasks share the 1-slot `duckdb` pool.
* **Assets**: `check_gold` updates the `retail_gold_marts` asset, which
  triggers the `retail_kpi_report` DAG.
"""

from __future__ import annotations

from datetime import date, timedelta

from airflow.sdk import PokeReturnValue, dag, task
from airflow.timetables.interval import CronDataIntervalTimetable
from cosmos import DbtTaskGroup
from retail.config import (
    DUCKDB_POOL,
    GOLD_MARTS_ASSET,
    SETTINGS,
    START_DATE,
    dbt_execution_config,
    dbt_profile_config,
    dbt_project_config,
    dbt_render_config,
)
from retail_pipeline import landing, pipeline, quality, warehouse
from retail_pipeline.datasets import DATASET_NAMES


@dag(
    dag_id="retail_daily",
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone="UTC"),
    start_date=START_DATE,
    catchup=True,
    max_active_runs=1,  # process days in order, one at a time
    default_args={"retries": 2, "retry_delay": timedelta(seconds=20), "retry_exponential_backoff": True},
    tags=["retail", "core"],
    doc_md=__doc__,
)
def retail_daily():
    @task(map_index_template="{{ task.op_kwargs['dataset'] }}")
    def extract(dataset: str, ds: str | None = None) -> str:
        """Pull one day of `dataset` into the landing zone. Retries absorb flaky sources."""
        return str(pipeline.extract(dataset, date.fromisoformat(ds), SETTINGS).path)

    @task.sensor(poke_interval=10, timeout=600, mode="reschedule")
    def landing_complete(ds: str | None = None) -> PokeReturnValue:
        """Wait until every dataset's `_SUCCESS` marker exists for this day."""
        day = date.fromisoformat(ds)
        missing = [n for n in DATASET_NAMES if not landing.is_complete(SETTINGS.landing_dir, n, day)]
        return PokeReturnValue(is_done=not missing, xcom_value=missing)

    @task(pool=DUCKDB_POOL, map_index_template="{{ task.op_kwargs['dataset'] }}")
    def load(dataset: str, ds: str | None = None) -> int:
        return pipeline.load(dataset, date.fromisoformat(ds), SETTINGS).rows

    @task(pool=DUCKDB_POOL)
    def check_raw(ds: str | None = None) -> list[str]:
        with warehouse.connect(SETTINGS.duckdb_path, read_only=True) as con:
            results = quality.all_raw_checks(con, date.fromisoformat(ds))
        return [f"{r.name}: {r.detail}" for r in quality.raise_on_failure(results)]

    dbt = DbtTaskGroup(
        group_id="dbt",
        project_config=dbt_project_config,
        profile_config=dbt_profile_config,
        execution_config=dbt_execution_config,
        render_config=dbt_render_config,
        operator_args={"pool": DUCKDB_POOL, "install_deps": False},  # must match RenderConfig.dbt_deps
        default_args={"retries": 0},
    )

    @task(pool=DUCKDB_POOL, outlets=[GOLD_MARTS_ASSET])
    def check_gold(ds: str | None = None, outlet_events=None) -> str:
        with warehouse.connect(SETTINGS.duckdb_path, read_only=True) as con:
            result = quality.check_gold_freshness(con, date.fromisoformat(ds))
        quality.raise_on_failure((result,))
        # Attach the business date to the asset event; the report DAG reads it.
        outlet_events[GOLD_MARTS_ASSET].extra = {"batch_date": ds}
        return result.detail

    extracted = extract.expand(dataset=list(DATASET_NAMES))
    loaded = load.expand(dataset=list(DATASET_NAMES))
    extracted >> landing_complete() >> loaded >> check_raw() >> dbt >> check_gold()


retail_daily()
