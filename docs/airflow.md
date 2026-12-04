# Airflow

> Version used here: **Apache Airflow 3.4 / astronomer-cosmos 1.16** (open source, Apache 2.0).
> Project: [`projects/airflow`](../projects/airflow). UI: http://127.0.0.1:8085

## What it is

Airflow is the most widely deployed open-source orchestrator. Pipelines are
**DAGs** defined in Python files in a `dags/` folder. A **DAG processor**
continuously parses those files, a **scheduler** creates **DAG runs**
according to each DAG's schedule, and an **executor** runs the **task
instances**. Everything is recorded in a metadata database and shown in the UI.

Airflow 3 (2025) modernized a lot: a new React UI, the Task SDK
(`from airflow.sdk import dag, task, Asset`), **assets** (formerly
"datasets") for data-aware scheduling, DAG versioning, and an API server that
isolates task code from the metadata DB.

## What it's best at (vs Dagster and Prefect)

**Strengths**
- **Industry standard.** It's the most likely of the three to appear in job
  descriptions and existing company stacks, and it has the most answered
  questions, blog posts and hosted offerings (Astronomer, AWS MWAA, Google
  Cloud Composer).
- **Huge integration ecosystem.** Hundreds of provider packages (AWS, GCP,
  Snowflake, Databricks, Slack, dbt Cloud…) with ready-made operators, hooks
  and sensors.
- **Time-based batch semantics.** Data intervals, `catchup`, and backfills by
  date range are deeply built in. Its scheduling model is the most mature of
  the three for "process each day/hour exactly once, in order".
- **Operational controls.** Pools, priorities, SLAs/deadlines, per-task
  retries/timeouts, and clearing and re-running any subset of tasks for any date.

**Weaknesses / trade-offs**
- **The heaviest to run and learn**: a scheduler, DAG processor, API server,
  triggerer, metadata DB, plus constraints-file installs. Logical dates
  confuse nearly everyone at first.
- **The DAG shape is fixed at parse time.** Dynamic task mapping helps, but you
  can't write arbitrary Python control flow across tasks like in Prefect.
- **Top-level DAG code runs on every parse** (every ~30s here), so slow
  imports or API calls at module level hurt the whole system.
- **Data passing is via XCom** (small values in the DB), not return values.
  Large data should go through storage, as it does here.
- **dbt support comes via Cosmos**, which renders models as tasks. Useful, but
  you see tasks, not first-class data assets with history like Dagster's.

## Logical dates and data intervals

This is the #1 Airflow concept to get right.

A daily DAG run **about** 2026-11-15 has a *data interval* of
`[2026-11-15 00:00, 2026-11-16 00:00)`. It can only run *after* the interval
ends, so it starts just after midnight on the 16th. Templates like `{{ ds }}`
and `data_interval_start` refer to the 15th.

Airflow 3 changed the default: a plain `schedule="@daily"` now uses
`CronTriggerTimetable`, where the logical date is *when it fires* and there is
no interval. That's fine for "do X at 2am", but for "process yesterday's data"
you'd have to subtract a day yourself. `retail_daily` opts back into intervals
explicitly:

```python
schedule=CronDataIntervalTimetable("0 0 * * *", timezone="UTC")
```

so `ds` is always *the business day being processed*. (Heads-up: the run **id** is
named after when the run became due, so the run that processed 2026-11-01 is
called `scheduled__2026-11-02T00:00:00+00:00`. Trust `ds` and the data interval
columns, not the id.) That is what makes
`catchup` and backfills line up with partitions.

## Core concepts → where they are in this repo

| Concept | What it is | In this repo |
|---|---|---|
| **DAG** | A pipeline definition: tasks + dependencies + schedule | `dags/retail_daily.py`, `retail_kpi_report.py`, `retail_dbt_maintenance.py` |
| **Task / operator** | One unit of work; operators are task templates | `@task` functions, `BashOperator`, Cosmos's `DbtRunLocalOperator` |
| **TaskFlow API** | `@task` functions; return values pass via XCom automatically | all `@task`s in `retail_daily.py` |
| **DAG run / task instance** | One execution of a DAG for one logical date; one task within it | the Grid view |
| **Timetable** | How runs are scheduled | `CronDataIntervalTimetable` (see above) |
| **catchup** | Create runs for every missed interval since `start_date` | `catchup=True` on `retail_daily` |
| **Backfill** | Explicit runs for a date range | `task backfill -- 2026-11-01 2026-11-07` |
| **Dynamic task mapping** | `.expand()` creates N task instances at runtime | `extract.expand(dataset=...)`, `load.expand(...)` |
| **Sensor** | A task that waits for a condition | `@task.sensor` `landing_complete` (waits for `_SUCCESS` files) |
| **Pool** | Caps concurrent task instances across DAGs | `duckdb` pool (1 slot), created by `task start` |
| **Asset** (data-aware scheduling) | A logical data object; tasks declare `outlets`, DAGs can be scheduled on assets | `GOLD_MARTS_ASSET` in `retail/config.py` → `retail_kpi_report` |
| **Asset event extras** | Metadata attached when an asset updates | `check_gold` sets `{"batch_date": ds}`; the report reads it |
| **XCom** | Small values passed between tasks via the DB | TaskFlow return values (paths, row counts) |
| **Params** | Typed run-time parameters with a UI form | `retail_dbt_maintenance` (command + full refresh) |
| **Retries** | `retries`, `retry_delay`, `retry_exponential_backoff` | `default_args` on `retail_daily` |
| **Cosmos** | Renders a dbt project as a task group (run + test per model) | `DbtTaskGroup` in `retail_daily.py`, configs in `retail/config.py` |
| **Standalone mode** | All components in one process tree, for local dev | `airflow standalone` (started by `task start`) |

## Project tour

```
projects/airflow/
├── Taskfile.yml                     start/stop/test/unpause/trigger/backfill/clean
├── requirements.txt                 Airflow venv (installed WITH constraints)
├── requirements-dbt.txt             separate dbt venv (.dbt-venv)
├── constraints/                     the official Airflow 3.4.0 / py3.12 constraints file
├── dags/
│   ├── retail_daily.py              ← start reading here
│   ├── retail_kpi_report.py         asset-scheduled DAG
│   ├── retail_dbt_maintenance.py    manual DAG with a Params form
│   ├── retail/config.py             paths, pool, asset, Cosmos configs
│   └── .airflowignore               don't parse retail/ as DAG files
└── tests/                           DAG integrity + task-logic tests
```

### `retail_daily` graph

```
extract[×5] ──► landing_complete (sensor) ──► load[×5] ──► check_raw ──► dbt (task group) ──► check_gold ──► (asset event)
                                                                         stg_*.run → stg_*.test → int_* … → mart_*
```

### Why two virtualenvs?

Airflow must be installed against its **constraints file**, which pins about 750
transitive dependencies to versions the Airflow team has tested together.
Installing dbt into that environment produced a broken combination
(a pre-release dbt-core 2.0 with an ancient dbt-duckdb). So, as the Cosmos docs
recommend, dbt lives in `.dbt-venv` and Cosmos calls its `dbt` binary as a
subprocess (`InvocationMode.SUBPROCESS`). Both venvs belong to this project
and are created by `task setup`/`task start`.

## Setup

```bash
cd projects/airflow
task start      # creates .venv + .dbt-venv, migrates the DB, creates the pool, runs `airflow standalone`
task unpause    # unpause retail_daily + retail_kpi_report → catchup begins
task stop
```

- `AIRFLOW_HOME=./.airflow` holds the SQLite metadata DB, logs and config.
- The UI has no login (`SIMPLE_AUTH_MANAGER_ALL_ADMINS=True`), for local use only.
- Port 8085, not the usual 8080 (which is often taken). Override with
  `AIRFLOW_PORT=9090 task start`.
- DAGs start **paused**. When you unpause `retail_daily` with
  `catchup=True` and `start_date=2026-11-01`, it creates one run per day since
  then and works through them **in order, one at a time** (`max_active_runs=1`).
  Each run takes about a minute because Cosmos runs each dbt model as its own
  subprocess, serialized by the `duckdb` pool.

## Guided tour

1. **Grid view.** Open `retail_daily`. Columns are DAG runs (days), rows are
   tasks. Click the `dbt` group to expand the per-model run/test tasks.
2. **Mapped tasks.** Click `extract` → *Mapped tasks*. There's one instance per
   dataset, labelled by `map_index_template`.
3. **Sensor.** `landing_complete` uses `mode="reschedule"`: between checks it
   frees its worker slot instead of sleeping in it.
4. **Assets.** *Assets* page → `retail_gold_marts`: each successful
   `retail_daily` run produces an event, which triggers `retail_kpi_report`.
   During catchup, several events may be batched into one report run, which
   is why `batch_dates_from_events` handles lists.
5. **Backfill.** `task backfill -- 2026-11-01 2026-11-03` (or *Trigger →
   Backfill* in the UI). Already-successful runs are reprocessed because of
   `--reprocess-behavior completed`.
6. **Clear and re-run.** Select any task in any past run → *Clear*.
   Airflow re-runs it (and optionally downstream tasks) for that date. Safe
   because every step is idempotent.
7. **Params form.** Trigger `retail_dbt_maintenance` → choose `build` +
   `full_refresh`.
8. **Retries.** `RETAIL_FAILURE_RATE=0.4 task restart` → extract tasks show
   *up_for_retry* and recover.

## Gotchas found while building this

- **`airflow standalone` launches `airflow …` sub-processes by name**, so the
  venv's `bin/` must be on `PATH`. The Taskfile handles it.
- **Cosmos validation rules:** `env_vars` belong on `ProjectConfig` (not
  `RenderConfig`); `RenderConfig.invocation_mode` must match a custom
  `dbt_executable_path`; `RenderConfig.dbt_deps` must equal
  `operator_args["install_deps"]`.
- **Multi-parent dbt tests** (e.g. a `relationships` test between `stg_sales`
  and `stg_products`) got attached to one parent's test task and ran before
  the other model existed. `should_detach_multiple_parents_tests=True` gives
  them their own task.
- **DAG parsing needs the metadata DB.** Cosmos caches `dbt ls` output in
  Airflow Variables, so even the tests run `airflow db migrate` first.
- **Unpausing right after a fresh start can race the DAG processor.**
  `task unpause` runs `airflow dags reserialize` first.

## Extending it

### Add a task

```python
@task(pool=DUCKDB_POOL)
def row_counts(ds: str | None = None) -> dict[str, int]:
    with warehouse.connect(SETTINGS.duckdb_path, read_only=True) as con:
        return {t: warehouse.row_count(con, t) for t in ("raw_sales", "raw_ga_sessions")}

... >> check_gold() >> row_counts()
```

### Add a new DAG
Drop a new `.py` file in `dags/`. The DAG processor picks it up within ~30s.
Keep module-level code cheap (no DB or API calls at import time).

### Use a provider operator
Providers are separate packages, e.g.
`apache-airflow-providers-slack`. Add them to `requirements.txt` and re-run
`task setup`; the constraints file pins compatible versions:

```python
from airflow.providers.slack.notifications.slack_webhook import SlackWebhookNotifier
@dag(..., on_failure_callback=SlackWebhookNotifier(slack_webhook_conn_id="slack", text="{{ dag.dag_id }} failed"))
```

### Add a connection or variable
```bash
.venv/bin/airflow connections add my_pg --conn-uri postgresql://user:pass@host:5432/db
.venv/bin/airflow variables set report_recipients "team@example.com"
```
(Run these with the same env as the Taskfile, or set `AIRFLOW_HOME=./.airflow`.)

### Data-aware scheduling patterns
```python
schedule=(ASSET_A & ASSET_B)            # wait for both
schedule=(ASSET_A | ASSET_B)            # either
schedule=AssetOrTimeSchedule(timetable=CronTriggerTimetable("0 6 * * *", timezone="UTC"), assets=[ASSET_A])
```

### Cosmos options worth trying
- `RenderConfig(select=["path:models/gold"])`: render only part of the project.
- `TestBehavior.BUILD`: run `dbt build` per model instead of separate run/test tasks.
- `LoadMode.DBT_MANIFEST` with a pre-built `manifest.json`: much faster DAG parsing.

## Testing

`tests/test_dag_integrity.py` is the classic "every Airflow repo should have
this" suite:

```python
dagbag = DagBag(dag_folder="dags")
assert dagbag.import_errors == {}
```

`tests/test_task_logic.py` calls TaskFlow functions directly via
`dag.get_task("load").python_callable(dataset="sales", ds="2026-11-10")`, so no
scheduler is needed. For full runs locally, `airflow dags test retail_daily 2026-11-10`
executes a whole DAG run in one process.

Run with `task test`.

## Free vs paid

- **Apache Airflow** (used here): fully open source, and you operate everything.
- **Managed Airflow**: **Astronomer (Astro)** (by the main Airflow
  contributors; the Astro CLI is free for local dev), **AWS MWAA**, **Google
  Cloud Composer**, **Azure**. You pay for hosted schedulers/workers. Your
  DAG code stays the same.

## Learn more
- Docs: https://airflow.apache.org/docs/apache-airflow/stable/
- Airflow 3 changes: https://airflow.apache.org/docs/apache-airflow/stable/installation/upgrading_to_airflow3.html
- Astronomer Academy (free courses): https://academy.astronomer.io
- Cosmos: https://astronomer.github.io/astronomer-cosmos/
