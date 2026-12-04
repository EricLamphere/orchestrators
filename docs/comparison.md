# Dagster vs Prefect vs Airflow

The same pipeline, built three times. The code that does the work (`shared/`)
is identical, so every difference below is a difference in *orchestration*.

## One-line summaries

- **Dagster**: "Declare the data assets you want; Dagster keeps them up to date and shows you their lineage and health."
- **Prefect**: "Write normal Python; Prefect makes it observable, retryable and schedulable."
- **Airflow**: "Define DAGs of tasks that run once per time interval, with a huge library of operators and battle-tested scheduling."

## Concept map

| Concept | Dagster | Prefect | Airflow |
|---|---|---|---|
| Unit of work | asset (op underneath) | task | task / operator |
| Pipeline | asset graph / job | flow | DAG |
| Where the graph comes from | asset dependencies, known before running | built at runtime as code executes | parsed from DAG files, fixed per run |
| One execution | run | flow run | DAG run |
| Passing data | IO managers / shared storage | return values (in-process) | XCom (small values) / shared storage |
| Schedule | `ScheduleDefinition` / `build_schedule_from_partitioned_job` | deployment `cron=` | DAG `schedule=` (timetable) |
| React to events | sensors, declarative automation | deployment triggers / automations | sensors, asset-scheduled DAGs |
| "Run downstream when upstream changes" | `AutomationCondition.eager()` | deployment trigger on a custom event | `schedule=[Asset(...)]` |
| Time slices | partitions | (parameters) | data intervals / logical dates |
| Backfill | UI/CLI over partition ranges; backfill policies | loop/subflows or many parameterized runs | `catchup`, `airflow backfill create` |
| Fan-out | multi-assets, dynamic partitions/outputs | `.map()` | `.expand()` (dynamic task mapping) |
| Retries | `RetryPolicy` | `retries=`, `retry_delay_seconds=`, jitter | `retries`, `retry_delay`, exponential backoff |
| Caching / skip unchanged work | code versions + data versions | cache policies | (none built in) |
| Concurrency limit | pools (`pool="duckdb"`) | global concurrency limits | pools |
| Data quality | asset checks (can block) | tasks that raise; artifacts | tasks that raise; SQL check operators |
| Lineage | first-class global asset graph | assets/events (lighter) | assets + OpenLineage |
| Freshness | `FreshnessPolicy` | SLAs (Cloud) / automations | deadlines / SLA callbacks |
| Alerts on failure | run-failure sensor | `on_failure` hooks, automations | `on_failure_callback`, notifiers |
| Secrets / config | resources + `EnvVar` | blocks, variables | connections, variables |
| dbt | **dagster-dbt**: each model is an asset, tests are checks | **prefect-dbt**: each node is a task run | **Cosmos**: each model is a task (+ test task) |
| Local dev command | `dagster dev` | `prefect server start` + `serve()` | `airflow standalone` |
| Test style | `materialize()` in-process | call flows as functions + test harness | `DagBag` integrity + call task callables |

## The same step, three ways

**Extract every dataset for a day, then load them:**

```python
# Dagster: one partitioned asset per dataset (factory)
@dg.asset(key=["raw", dataset.table], partitions_def=daily_partitions, retry_policy=..., pool="duckdb")
def _raw_asset(context, retail):
    for key in context.partition_keys:
        pipeline.extract(dataset.name, date.fromisoformat(key), retail.settings())
        pipeline.load(dataset.name, date.fromisoformat(key), retail.settings())
```

```python
# Prefect: fan out at runtime; futures carry dependencies
extracted = extract_dataset.map(DATASET_NAMES, unmapped(day))
loaded = load_dataset.map(extracted)
```

```python
# Airflow: dynamic task mapping inside a fixed DAG shape
extracted = extract.expand(dataset=list(DATASET_NAMES))
loaded = load.expand(dataset=list(DATASET_NAMES))
extracted >> landing_complete() >> loaded
```

**Run dbt:**

| Dagster | Prefect | Airflow |
|---|---|---|
| `yield from dbt.cli(["build"], context=context).stream()` inside `@dbt_assets`. Dagster picks the `--select` for the models this run targets. | `PrefectDbtRunner(settings=...).invoke(["build"])` inside a flow. Each node becomes a task run. | `DbtTaskGroup(...)`. Cosmos renders each model as tasks at parse time and runs them via `.dbt-venv/bin/dbt`. |

**Trigger the KPI report after the pipeline:**

| Dagster | Prefect | Airflow |
|---|---|---|
| `automation_condition=eager()` on the report asset | `emit_event("retail.gold.updated", payload={"batch_date": ...})` + `DeploymentEventTrigger(expect={"retail.gold.updated"}, parameters={"batch_date": "{{ event.payload.batch_date }}"})` | `schedule=[GOLD_MARTS_ASSET]` + `outlets=[...]` on `check_gold` |

## What each felt like to build

| | Dagster | Prefect | Airflow |
|---|---|---|---|
| Non-blank, non-comment orchestration code | ~215 lines | ~330 (~200 without the weather showcase) | ~190 |
| Setup friction | low (`uv sync`, `dagster dev`) | lowest | highest (constraints file, separate dbt venv, PATH quirk, DB init) |
| Gotchas hit | `__future__` annotations, eager vs missing partitions, automation sensor default-off | HTTP mocks catching Prefect's client, dbt holding a DuckDB connection | Cosmos config validation, multi-parent dbt tests, logical-date semantics |
| Best "aha" moment | Clicking a dbt model and seeing lineage, SQL, checks and history in one place | `.map()` + caching on the weather API with zero boilerplate | Unpausing a DAG and watching `catchup` process a month of days in order |

## Choosing

**Pick Dagster when** your work is mostly *building data assets*
(warehouse tables, dbt, ML features), you care about lineage, freshness and
data quality as first-class concerns, and you want partitions and backfills
that understand your data.

**Pick Prefect when** your work is mostly *Python processes*: API ingestion,
ML training, operational automations, event-driven jobs. Also when you want the
smallest possible gap between a script and a production workflow, or when the
shape of the work is decided at runtime.

**Pick Airflow when** you need to fit into an existing ecosystem or team
that already knows it, you rely on many off-the-shelf integrations, or your
workloads are classic time-interval batch jobs with strict "every day exactly
once, in order" semantics. Also when you want a managed offering from your
cloud provider.

In practice many companies run Airflow (legacy and integrations) with dbt,
and newer data teams increasingly choose Dagster for dbt-centric platforms or
Prefect for Python-heavy work. Knowing all three makes it easy to read any of
them.

## Free vs paid at a glance

| | Open source (used here) | Hosted / paid |
|---|---|---|
| Dagster | Dagster OSS: full product, self-hosted | Dagster+ (serverless or hybrid; branch deployments, insights, alerting, RBAC) |
| Prefect | Prefect server: full orchestration, self-hosted | Prefect Cloud (free hobby tier; paid adds RBAC/SSO/audit, managed execution) |
| Airflow | Apache Airflow: full product, self-hosted | Astronomer, AWS MWAA, Google Cloud Composer, Azure |

All three hosted options are mostly *control plane as a service*. Your
pipeline code is the same as what's in this repo.
