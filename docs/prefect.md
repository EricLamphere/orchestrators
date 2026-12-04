# Prefect

> Version used here: **Prefect 3.9 / prefect-dbt 0.8** (open source, Apache 2.0).
> Project: [`projects/prefect`](../projects/prefect). UI: http://127.0.0.1:4200

## What it is

Prefect turns ordinary Python functions into observable, retryable workflows.
Decorate a function with `@flow` and the functions it calls with `@task`, and
you get state tracking, retries, caching, concurrency, logging and a UI with
almost no other ceremony. The graph is built **at runtime**, as your code
executes, so loops, `if` statements and fan-outs sized by data all just work.

To run flows on a schedule or on events, you create **deployments**: a flow
plus a schedule, trigger, parameters and infrastructure. This repo uses
`serve()`, the simplest option: one long-running Python process that registers
deployments and executes their runs.

## What it's best at (vs Dagster and Airflow)

**Strengths**
- **Lowest friction.** A flow is a Python function. There's no DAG file format,
  no asset definitions, and no separate parse step. Existing scripts become
  flows in minutes.
- **Dynamic workflows.** `task.map(items)` fans out to N tasks decided at
  runtime; normal Python control flow works inside flows. (Airflow has
  dynamic mapping too, but within a DAG shape fixed at parse time.)
- **Resilience primitives.** Retries with backoff and jitter, timeouts,
  result **caching** (skip work whose inputs haven't changed), and global
  concurrency/rate limits, all as decorator arguments.
- **Event-driven automation.** Everything emits events; deployments can be
  triggered by events ("when flow X completes", "when a webhook fires").
- **Operational and ML workflows.** Calling APIs, training models, sending
  notifications: work that isn't "build a table" fits naturally.

**Weaknesses / trade-offs**
- **Task-centric.** No built-in, persistent asset graph or lineage like
  Dagster's. (Prefect has added *assets* that dbt/tasks can emit, but they're
  less central.)
- **Backfills aren't a first-class concept.** You write a loop or parameterize
  runs yourself (see `flows/backfill.py`). Airflow and Dagster have UI
  workflows for this.
- **Fewer pre-built integrations** than Airflow's provider ecosystem.
- Because the graph only exists at runtime, you can't see a pipeline's
  structure before it runs.

## Core concepts → where they are in this repo

| Concept | What it is | In this repo |
|---|---|---|
| **Flow** | A `@flow`-decorated function; the unit that gets a run, state, logs | `flows/daily_pipeline.py`, `backfill.py`, `kpi_report.py`, `weather_ingestion.py` |
| **Task** | A `@task`-decorated function called from a flow; its own state, retries, caching | `extract_dataset`, `load_dataset`, `fetch_weather`, … |
| **Subflow** | A flow called from another flow; shows as a child run | `backfill` calls `daily_pipeline` per day |
| **`.map()` / `.submit()`** | Run tasks concurrently; return futures | `extract_dataset.map(DATASET_NAMES, unmapped(day))` |
| **Futures** | Passing a future into another task creates a dependency | `load_dataset.map(extracted)` |
| **Retries** | `retries=`, `retry_delay_seconds=`, `retry_jitter_factor=` | `extract_dataset`, `fetch_weather` |
| **Cache policy** | Reuse a task's result when its cache key matches | `fetch_weather`: `INPUTS + TASK_SOURCE`, 7-day expiry |
| **Global concurrency limit** | Named slot pool shared by all runs | `duckdb` limit (1 slot) in `common.py`, created by `task start` |
| **State hooks** | Functions called on completion/failure/crash | `hooks.write_failure_alert` (`on_failure=`) |
| **Artifacts** | Tables/Markdown attached to a run in the UI | raw-quality table, KPI report Markdown |
| **Deployment** | A flow + schedule/trigger + default params, runnable from the API/UI | `serve.py` → `build_deployments()` |
| **`serve()`** | Long-running process that polls for and executes scheduled runs | `python -m retail_prefect.serve` (started by `task start`) |
| **Events** | Everything emits events; you can emit your own | `emit_gold_updated()` in `common.py` |
| **Triggers / automations** | Start a deployment when events match (with Jinja-templated parameters) | `DeploymentEventTrigger` on `kpi_report` |
| **Server** | API + UI + scheduler + event system (SQLite locally) | `prefect server start`, data in `.prefect/` |
| **Work pools & workers** | The production alternative to `serve()`: infra-specific workers (Docker, K8s, ECS…) | not used here; see "Extending" |

## Project tour

```
projects/prefect/
├── Taskfile.yml                 start/stop/test/run/backfill/weather/clean
├── pyproject.toml               deps (uv)
├── src/retail_prefect/
│   ├── serve.py                 ← start reading here: every deployment
│   ├── flows/
│   │   ├── daily_pipeline.py    core: map extracts → map loads → checks → dbt
│   │   ├── backfill.py          loop of subflows, dbt once at the end
│   │   ├── kpi_report.py        event-triggered report
│   │   └── weather_ingestion.py showcase: real API, fan-out, retries, caching
│   ├── dbt.py                   PrefectDbtRunner (one task per dbt node)
│   ├── weather.py               Open-Meteo request/validation/upsert
│   ├── common.py                settings, default date, duckdb concurrency slot
│   └── hooks.py                 on_failure → data/alerts.log
└── tests/                       prefect_test_harness, respx-mocked HTTP
```

### How data flows here

```
retail-daily-pipeline/daily   (cron 02:00)
   extract ×5 (mapped, retried) → load ×5 (mapped) → check_raw_layer → dbt build (task per node)
        │
        └─ emit_event("retail.gold.updated", payload={batch_date}) ──► retail-kpi-report/on-gold-updated (event trigger)

weather-ingestion/daily       (cron 03:00)
   fetch_weather ×3 stores (mapped, cached, retried) → load_weather → main_raw.raw_weather

retail-backfill/manual        (run on demand with start_date/end_date)
   daily_pipeline subflow per day (no dbt) → dbt build once
```

## Setup

```bash
cd projects/prefect
task start      # uv sync → .venv, Prefect server, concurrency limit, serve process
task stop
```

`task start`:
1. `uv sync` creates/refreshes `.venv`.
2. Starts `prefect server start` on port 4200 (`PREFECT_HOME=./.prefect`, so
   history stays in the project, separate from any `~/.prefect`).
3. Creates the `duckdb` global concurrency limit if it doesn't exist.
4. Starts `python -m retail_prefect.serve`, which registers the four deployments
   and waits for runs.

`task logs` follows the serve process log (flow output appears there and in the
UI). `task status` shows both processes.

## Guided tour

1. **Run the pipeline.** `task run -- 2026-12-01` (or *Deployments →
   retail-daily-pipeline/daily → Run → Custom run* in the UI). Open the flow run:
   five `extract-*` task runs ran concurrently, then `load-*`, then one task per
   dbt model/test (from `PrefectDbtRunner`).
2. **Watch the trigger.** After dbt finishes, the flow emits a custom
   `retail.gold.updated` event, and a `retail-kpi-report` run starts by itself
   with `batch_date` templated from the event payload. Look at *Event feed*
   to find the event, and at the report run's parameters. The report is a Markdown
   **artifact** on the run, and a file in `data/reports/`.
3. **Real API + caching.** `task weather -- 2026-12-01` calls Open-Meteo for
   three cities. Run it again: the fetch tasks finish instantly in a
   **Cached** state. Change the `fetch_weather` source code and they'll
   re-fetch (that's `TASK_SOURCE` in the cache key).
4. **Backfill.** `task backfill -- 2026-11-01 2026-11-07`, then open the
   parent run to see seven child subflow runs.
5. **Retries.** `RETAIL_FAILURE_RATE=0.4 task restart`, then `task run -- 2026-12-02`.
   Some extract tasks go *AwaitingRetry → Retrying → Completed*. With
   `RETAIL_FAILURE_RATE=1`, the flow fails and `data/alerts.log` gets a line.
6. **Concurrency.** *Concurrency* page → `duckdb`: watch slots being taken while
   loads and dbt run, and runs queue when two flows overlap.

## Gotchas found while building this

- **Mocking HTTP in tests also mocks Prefect's own API client** (it uses
  httpx too). `tests/test_weather.py` passes `127.0.0.1` through respx.
- **dbt-duckdb keeps the database open after an in-process run**, so a later
  read-only DuckDB connection in the same process is refused.
  `warehouse.connect()` falls back to sharing the read-write instance.
- `concurrency("duckdb", strict=False)` silently degrades to "no limit" if the
  limit wasn't created. `task start` creates it.

## Extending it

### Add a task to a flow

```python
@task(retries=2, retry_delay_seconds=10)
def notify(summary: str) -> None:
    # call Slack, email, a webhook...
    ...

@flow(name="retail-daily-pipeline", ...)
def daily_pipeline(...):
    ...
    notify(f"Loaded {total} rows for {day}")
```

### Add a new deployment

Add another `.to_deployment(...)` in `serve.py` and `task restart`:

```python
weekly_full_refresh.to_deployment(name="weekly", cron="0 5 * * 0", parameters={"full_refresh": True})
```

### Add an event trigger

Built-in events (like `prefect.flow-run.Failed`) work too:

```python
from prefect.events.schemas.deployment_triggers import DeploymentEventTrigger

DeploymentEventTrigger(
    expect={"prefect.flow-run.Failed"},
    match_related={"prefect.resource.role": "flow", "prefect.resource.name": "weather-ingestion"},
)
```

### Pass event data into the triggered flow
Triggers can template parameters from the event; `serve.py` uses
`parameters={"batch_date": "{{ event.payload.batch_date }}"}`. Other fields are
available too, e.g. `{{ event.resource.id }}`.

> Why a custom event instead of `prefect.flow-run.Completed`? Backfill subflows
> also *complete*, but they skip dbt, so they'd trigger a report against a
> stale mart. Emitting a domain event ("gold updated for date X") states exactly
> what happened.

### Move from `serve()` to work pools (production pattern)

```bash
uv run prefect work-pool create local-pool --type process
uv run prefect worker start --pool local-pool
# then deploy: flow.from_source(...).deploy(name=..., work_pool_name="local-pool")
```

Workers pull runs from a pool and launch infrastructure (process, Docker,
Kubernetes, ECS…). `serve()` is the zero-infra version of the same idea.

### Use Prefect blocks for secrets/config
Blocks (e.g. `Secret`, `SlackWebhook`) store credentials server-side and load
them by name: `Secret.load("slack-token").get()`.

## Testing

```python
from prefect.testing.utilities import prefect_test_harness

@pytest.fixture(autouse=True, scope="session")
def prefect_harness():
    with prefect_test_harness():   # temporary local API + DB
        yield

def test_flow():
    assert daily_pipeline(batch_date=date(2026, 11, 10))  # flows are just functions
```

- Call flows directly; call `task_fn.fn(...)` to test a task's body without Prefect.
- `.with_options(retries=0, retry_delay_seconds=0)` keeps failure tests fast.
- `return_state=True` returns the final `State` instead of raising.

Run with `task test`.

## Free vs paid

- **Prefect OSS** (used here): server, UI, deployments, automations, concurrency,
  all self-hosted.
- **Prefect Cloud**: hosted control plane with a free hobby tier and paid
  tiers adding RBAC, SSO, audit logs, more automations and workspaces, and
  managed execution ("Prefect Managed" work pools). Check prefect.io for
  current limits and pricing.

## Learn more
- Docs: https://docs.prefect.io
- Tasks & caching: https://docs.prefect.io/v3/concepts/caching
- Events & automations: https://docs.prefect.io/v3/concepts/automations
- prefect-dbt: https://docs.prefect.io/integrations/prefect-dbt
