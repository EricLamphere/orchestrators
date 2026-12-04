# Dagster

> Version used here: **Dagster 1.13 / dagster-dbt 0.29** (open source, Apache 2.0).
> Project: [`projects/dagster`](../projects/dagster). UI: http://127.0.0.1:3000

## What it is

Dagster is an orchestrator built around **software-defined assets**: you declare
the *data products* that should exist (a table, a file, a model, a report) and
the code that produces each from its upstream assets. Dagster derives the graph,
tracks when each asset was last *materialized*, and can decide on its own what
needs updating.

The mental shift from Airflow/Prefect:

| Task-centric (Airflow, Prefect) | Asset-centric (Dagster) |
|---|---|
| "Run `load_sales`, then `dbt_run`, then `build_report`." | "`kpi_report` depends on `mart_sales_analytics`, which depends on `raw_sales`." |
| The UI shows *runs*. | The UI shows *assets* (plus the runs that updated them). |
| "Did the job succeed?" | "Is this table up to date, and did its checks pass?" |

You still get jobs, schedules and sensors, but they exist to *materialize assets*.

## What it's best at (vs Prefect and Airflow)

**Strengths**
- **dbt integration.** `dagster-dbt` turns *every dbt model into its own asset*
  and every dbt test into an asset check, with lineage from your raw tables
  straight through to the report. Neither Airflow (Cosmos approximates this
  with tasks) nor Prefect (`PrefectDbtRunner` gives per-node task runs) makes
  dbt models first-class data objects like this.
- **Lineage and observability for data**: the global asset graph, per-asset
  history, metadata (row counts, previews), and freshness status.
- **Partitions and backfills**: first-class time/static/dynamic partitions,
  partition-aware UI, and backfill policies (e.g. one run for 30 days).
- **Declarative automation**: "rebuild this when its parents change" instead of
  hand-wiring schedules for every downstream step.
- **Testability**: assets are plain functions; `materialize()` runs them
  in-process with swappable resources.

**Weaknesses / trade-offs**
- More concepts up front (assets, resources, definitions, automation
  conditions, IO managers…) than Prefect.
- Fits less naturally for *operational* workflows that don't produce data
  (send emails, call APIs, run a deploy). It can do them (ops/jobs), but
  Prefect and Airflow feel more natural there.
- Smaller integration ecosystem than Airflow's provider packages.
- APIs evolve quickly (several functions used here were renamed or
  superseded in the last few releases), so tutorials go stale.

## Core concepts → where they are in this repo

| Concept | What it is | In this repo |
|---|---|---|
| **Asset** | A persistent data object + the function that produces it | `assets/ingestion.py` (`raw/raw_*`), `assets/reports.py` |
| **AssetKey** | An asset's unique, path-like name (`raw/raw_sales`) | Raw keys match dagster-dbt's source keys, so lineage connects automatically |
| **Definitions** | The object Dagster loads: assets, checks, jobs, schedules, sensors, resources | `definitions.py` |
| **Code location** | A Python module/package that exposes `Definitions` | `retail_dagster.definitions` (`-m` flag in the Taskfile) |
| **Resource** | Configurable dependency injected into assets (DB clients, settings) | `resources.py` (`RetailResource`), `DbtCliResource` |
| **Partitions** | Slices of an asset (here: one per day) | `partitions.py` |
| **Backfill policy** | How multi-partition requests are executed | `BackfillPolicy.single_run()` on raw assets |
| **Asset check** | A data quality test attached to an asset; can *block* downstream | `build_raw_checks()` in `ingestion.py`; dbt tests become checks automatically |
| **Job** | A selection of assets to materialize together | `automation/schedules.py` (`daily_ingestion`) |
| **Schedule** | Cron trigger for a job | `daily_ingestion_schedule` (02:00, yesterday's partition) |
| **Sensor** | Code that polls for events and requests runs | `alert_on_run_failure` (run-status sensor) |
| **Declarative automation** | `AutomationCondition`s evaluated by a sensor; launches runs when conditions are true | `DBT_AUTOMATION` in `assets/dbt.py`, `eager()` on the report, `automation_sensor` |
| **Freshness policy** | "This asset should be updated within X hours" | gold dbt models and the KPI report |
| **Pool** | Concurrency limit shared by ops | `pool="duckdb"`, limit set in `.dagster/dagster.yaml` |
| **Instance** | Where run history, schedules and event logs are stored (`DAGSTER_HOME`) | `projects/dagster/.dagster/` |
| **Daemon** | Background process running schedules, sensors, automation, backfills, run queue | started by `dagster dev` |

## Project tour

```
projects/dagster/
├── Taskfile.yml                 start/stop/test/ingest/clean
├── pyproject.toml               deps (uv), [tool.dagster] module name
├── .dagster/dagster.yaml        instance config (pools, telemetry)
├── src/retail_dagster/
│   ├── definitions.py           ← start reading here
│   ├── resources.py             RetailResource → shared Settings
│   ├── partitions.py            DailyPartitionsDefinition from RETAIL_START_DATE
│   ├── assets/
│   │   ├── ingestion.py         raw asset + check factories (one per dataset)
│   │   ├── dbt.py               DbtProject, translator, @dbt_assets
│   │   └── reports.py           daily_kpi_report (partitioned, eager)
│   └── automation/
│       ├── schedules.py         daily ingestion job + schedule
│       └── sensors.py           failure alert + automation sensor
└── tests/test_definitions.py    graph shape + end-to-end materialization
```

### How data flows here

1. The **schedule** (or you) materializes the `ingestion` group for a day.
   Each raw asset extracts and loads its dataset; **blocking checks** then
   verify keys.
2. The **automation sensor** sees raw assets updated and launches a run for
   the dbt models (each has `DBT_AUTOMATION`, a slightly relaxed `eager()`).
3. When the gold marts update, the same sensor materializes the latest
   partition of `daily_kpi_report`.

There's only one schedule. Everything downstream reacts to data changes.

## Setup

```bash
cd projects/dagster
task start      # uv sync → .venv, then `dagster dev` in the background
task stop
```

`task start` runs `uv sync` (creating `.venv` if needed), checks port 3000 is
free, then launches `dagster dev -m retail_dagster.definitions`, which runs the
**webserver** (UI + GraphQL API) and the **daemon**. Both are stopped together by
`task stop`. Logs: `task logs` (or `.run/dagster.log`).

`dagster dev` also runs `dbt parse` on code reloads (`prepare_if_dev()`), so
editing a `.sql` file and clicking **Reload definitions** picks it up.

Useful extras: `task validate` (does the code location load?), `task test`,
`task ingest -- 2026-12-01`, `task clean` (wipes data + history).

## Guided tour

1. **See the graph.** Open *Assets → View lineage* (global asset graph).
   You'll see `raw/*` → `bronze/*` → `silver/*` → `gold/*` → `daily_kpi_report`,
   grouped by `ingestion`, `dbt_bronze`, `dbt_silver`, `dbt_gold`, `reporting`.
2. **Materialize one day.** Select the `ingestion` group → *Materialize* →
   pick a partition, e.g. `2026-12-01`. Or run `task ingest -- 2026-12-01`.
3. **Watch automation.** Within ~30s, *Automation → retail_automation* shows
   an evaluation that requested the dbt models; a run appears under *Runs*.
   Click any dbt asset to see its SQL, columns, check results and history.
4. **Backfill.** Select the `ingestion` group → *Materialize* → choose a range
   (e.g. `2026-11-01…2026-11-14`) → *Launch backfill*. Because of
   `BackfillPolicy.single_run()` this is **one run** that loops over 14
   partitions. Remove the policy and compare (14 runs, queued one at a time by
   the `duckdb` pool).
5. **Report.** `daily_kpi_report` shows a Markdown preview in its metadata;
   the file is in `data/reports/`.
6. **Break something.** `RETAIL_FAILURE_RATE=0.5 task restart`, then
   materialize: watch retries (`RetryPolicy`, exponential backoff) in the run
   timeline. If all retries fail, `alert_on_run_failure` appends to
   `data/alerts.log`.
7. **Freshness.** Gold assets have a freshness policy (warn after 26h, fail
   after 36h). Leave it a day and the UI flags them.

## Gotchas found while building this

- **Don't use `from __future__ import annotations` in asset modules.** Dagster
  inspects type annotations at runtime (`context: AssetExecutionContext`), and
  string annotations break it. The Dagster modules here don't import it.
- **`eager()` won't run if *any* upstream partition is missing.** An
  unpartitioned dbt model depends on *every* daily raw partition, so one
  un-backfilled day blocks it forever. `assets/dbt.py` uses
  `eager().without(~AutomationCondition.any_deps_missing())`.
- **The built-in `default_automation_condition_sensor` starts STOPPED.** This
  repo defines `retail_automation` with `default_status=RUNNING`.
- **dagster-dbt prefixes keys with the dbt schema** (`gold/mart_inventory`).
  Look keys up with `get_asset_key_for_model([retail_dbt_assets], "mart_inventory")`
  instead of hard-coding them.

## Extending it

### Add a new asset

```python
# src/retail_dagster/assets/top_products.py
import dagster as dg
from dagster_dbt import get_asset_key_for_model
from retail_pipeline import warehouse

from retail_dagster.assets.dbt import retail_dbt_assets
from retail_dagster.resources import RetailResource


@dg.asset(
    deps=[get_asset_key_for_model([retail_dbt_assets], "mart_sales_analytics")],
    group_name="reporting",
    automation_condition=dg.AutomationCondition.eager(),
    pool="duckdb",
)
def top_categories(retail: RetailResource) -> dg.MaterializeResult:
    with warehouse.connect(retail.settings().duckdb_path, read_only=True) as con:
        rows = con.execute(
            "select category, sum(net_revenue) rev from main_gold.mart_sales_analytics group by 1 order by 2 desc limit 3"
        ).fetchall()
    return dg.MaterializeResult(metadata={"top": dg.MetadataValue.json(dict(rows))})
```

Add it to `assets=[...]` in `definitions.py`, then click *Reload definitions*.

### Add a dbt model
Just add the `.sql` file to `shared/dbt/models/...` and reload. dagster-dbt
creates the asset and its checks, wires lineage, and the translator applies
group + automation automatically.

### Add an asset check

```python
@dg.asset_check(asset=dg.AssetKey(["raw", "raw_sales"]), blocking=True)
def no_negative_quantities(retail: RetailResource) -> dg.AssetCheckResult:
    with warehouse.connect(retail.settings().duckdb_path, read_only=True) as con:
        bad = con.execute("select count(*) from main_raw.raw_sales where quantity <= 0").fetchone()[0]
    return dg.AssetCheckResult(passed=bad == 0, metadata={"bad_rows": bad})
```

### Add a schedule or sensor

```python
weekly_backfill = dg.ScheduleDefinition(job=daily_ingestion_job, cron_schedule="0 6 * * 1")

@dg.sensor(job=daily_ingestion_job, minimum_interval_seconds=60)
def new_file_sensor(context: dg.SensorEvaluationContext):
    # e.g. look for files in an inbox folder and yield RunRequest(partition_key=..., run_key=filename)
    ...
```

Register them in `definitions.py`. Sensors and schedules default to STOPPED;
pass `default_status=dg.DefaultSensorStatus.RUNNING` or toggle them in the UI.

### Swap DuckDB for a real warehouse
Change `profiles.yml` and the `warehouse.py` connection. Assets stay the same.
That separation (resources vs asset logic) is a core Dagster idea.

### Advanced ideas
- Partition the dbt assets too (`partitions_def=daily_partitions` on
  `@dbt_assets`, passing `--vars` with the partition date).
- Use `AutomationCondition.on_cron("0 6 * * *")` on gold models to rebuild
  at most once a day.
- Try the newer `dg` CLI and components (`dg scaffold`, `dg dev`).

## Testing

`tests/test_definitions.py` shows the two main styles:

```python
result = dg.materialize([*raw_assets, *raw_asset_checks], partition_key="2026-11-10", resources=RESOURCES)
assert result.success
```

- **Definition tests**: load `defs`, assert on the asset graph (lineage,
  groups, automation conditions). Cheap and catch wiring mistakes.
- **Materialization tests**: run assets in-process with resources pointing at
  temp directories (see `tests/conftest.py`).

Run with `task test`.

## Free vs paid

- **Dagster OSS** (used here): everything in this repo, self-hosted. You run the
  webserver, daemon and a metadata DB (SQLite locally, Postgres in prod).
- **Dagster+** (paid, hosted control plane): serverless or hybrid execution,
  branch deployments per PR, cost/usage insights, built-in alerting, RBAC/SSO,
  catalog features. There's a free trial; check dagster.io for current pricing.

## Learn more
- Docs: https://docs.dagster.io
- Free courses (Dagster University): https://courses.dagster.io, especially "Dagster Essentials" and "Dagster & dbt"
- dagster-dbt guide: https://docs.dagster.io/integrations/libraries/dbt
- Declarative automation: https://docs.dagster.io/guides/automate/declarative-automation
