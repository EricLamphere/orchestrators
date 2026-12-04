# Architecture

## The pipeline

```mermaid
flowchart LR
    subgraph shared["shared/ (same for every tool)"]
        GEN["datagen.py<br/>deterministic fake source"]
        LAND[("landing/&lt;dataset&gt;/dt=YYYY-MM-DD/<br/>data.parquet + _SUCCESS")]
        RAW[("DuckDB main_raw.*<br/>+ _batch_date, _loaded_at")]
        DBT["dbt build<br/>bronze → silver → gold"]
        RPT["reports.py<br/>kpi_YYYY-MM-DD.md"]
    end
    GEN -- extract --> LAND -- load --> RAW -- quality checks --> DBT -- gold freshness check --> RPT
```

Five datasets flow through it. They're defined once in
`shared/src/retail_pipeline/datasets.py`:

| Dataset | Raw table | Load strategy | Why |
|---|---|---|---|
| `products` | `raw_products` | upsert on `product_id` | dimension: same catalog every day |
| `customers` | `raw_customers` | upsert on `customer_id` | dimension: reference list + daily signups |
| `sales` | `raw_sales` | replace the day's partition | fact: new orders every day |
| `ga_sessions` | `raw_ga_sessions` | replace the day's partition | fact: web sessions |
| `inventory_snapshots` | `raw_inventory_snapshots` | replace the day's partition | fact: daily stock levels per store/product |

All three orchestrators loop over this registry, so **adding a dataset there
adds it to every project at once** (see "Adding a dataset" below).

## What lives where

```
shared/src/retail_pipeline/
├── config.py      Settings from env vars (paths, start date, failure rate)
├── reference.py   static customers/products copied from your duckdb_dbt seeds
├── datagen.py     pure functions: date → rows (deterministic per date)
├── schemas.py     Arrow schemas for the landed Parquet files
├── datasets.py    the dataset registry
├── landing.py     write/read the Hive-partitioned landing zone (atomic writes + _SUCCESS)
├── warehouse.py   DuckDB connect (with lock retry) + idempotent batch loads
├── pipeline.py    extract(), load(): the two steps orchestrators call
├── quality.py     raw-layer and gold-layer checks
├── reports.py     KPI report from the gold marts
└── cli.py         `retail-pipeline extract|load|report`, which needs no orchestrator
```

Each orchestrator project contains **only orchestration code**: wiring these
functions into assets, flows or DAGs, plus schedules, retries, sensors and alerts.

## Environment variables

Every project's Taskfile sets these, pointing at **its own** `data/` folder:

| Variable | Meaning | Default |
|---|---|---|
| `RETAIL_DATA_DIR` | landing zone, reports, dbt artifacts, alerts | `./data` |
| `RETAIL_DUCKDB_PATH` | warehouse file the Python code uses | `$RETAIL_DATA_DIR/warehouse.duckdb` |
| `DUCKDB_PATH` | same file, read by `shared/dbt/profiles.yml` | set by Taskfile |
| `DBT_PROFILES_DIR` | where `profiles.yml` lives | `shared/dbt` |
| `DBT_PROJECT_DIR` | the dbt project | `shared/dbt` |
| `RETAIL_START_DATE` | first partition / Airflow `start_date` | `2026-11-01` |
| `RETAIL_FAILURE_RATE` | probability (0–1) that an extract fails, to exercise retries | `0` |

Try `RETAIL_FAILURE_RATE=0.3 task start` and watch each tool's retries kick in.

## Why one DuckDB file per orchestrator

DuckDB is an embedded database: **one process may hold a file read-write at a
time**. If all three tools shared a warehouse they would constantly fail with
`Could not set lock on file`. So each project writes to
`projects/<tool>/data/warehouse.duckdb`. Within each project, writes are
serialized with a 1-slot limit:

| Tool | Mechanism | Where |
|---|---|---|
| Dagster | `pool="duckdb"` on assets; `concurrency.pools.default_limit: 1` | `projects/dagster/.dagster/dagster.yaml` |
| Prefect | global concurrency limit `duckdb` (1 slot) | `projects/prefect/src/retail_prefect/common.py` |
| Airflow | pool `duckdb` (1 slot) | `projects/airflow/dags/retail/config.py`, created by `task start` |

`warehouse.connect()` also retries with exponential backoff when it hits a lock,
as a second line of defence. In production you'd use a server database
(Postgres, Snowflake, BigQuery…) and this problem mostly disappears.

## The dbt project (`shared/dbt`)

`shared/dbt` is a **copy** of `../dbt_projects/duckdb_dbt` (models, macros,
tests, semantic layer), so experiments here never break your original
project. Differences from the original:

1. **No seeds.** Raw data comes from the orchestrators. The sources in
   `models/bronze/_bronze__sources.yml` already pointed at schema `main_raw`,
   which is exactly where dbt put the seeds, so they work unchanged.
2. **`stg_sales.loaded_at`** comes from the loader's `_loaded_at` column instead
   of `current_timestamp`.
3. **`int_sales_enriched` is incremental on `loaded_at`** instead of `order_ts`.
   Filtering on order time silently skipped backfilled days (their orders are
   *older* than the newest row). Filtering on load time picks them up. This is a
   classic incremental-model pitfall, and backfills are how you find it.
4. Removed `limit 1000` on customers in `int_sales_enriched`, since daily signups
   push past 1,000 customers.
5. Added `shared/dbt/profiles.yml`, which reads the warehouse path from `DUCKDB_PATH`.

Each orchestrator writes dbt artifacts (`target/`) to its own
`data/dbt-target`, so they never overwrite each other.

Run dbt by hand against any project's warehouse:

```bash
task dbt -- dagster build --select mart_sales_analytics
task query P=dagster -- "select * from main_gold.mart_sales_analytics order by order_date desc limit 5"
```

## Schemas in each warehouse

| Schema | Written by | Contents |
|---|---|---|
| `main_raw` | orchestrator load step | `raw_*` tables (+ `raw_weather` in Prefect) |
| `main_bronze` | dbt | `stg_*` views |
| `main_silver` | dbt | `int_*` tables |
| `main_gold` | dbt | `mart_*` tables |

## Adding a dataset (touches every project)

1. Write `generate_<name>(day) -> tuple[Row, ...]` in `datagen.py`.
2. Add an Arrow schema in `schemas.py`.
3. Register it in `datasets.py` (choose `PARTITION` or `UPSERT`).
4. Add a source table in `shared/dbt/models/bronze/_bronze__sources.yml` and a
   `stg_` model that selects from it.
5. Add tests in `shared/tests/`.

Then restart each orchestrator. Dagster gets a new `raw/raw_<name>` asset,
Prefect's `.map()` grows by one, and Airflow's mapped `extract`/`load` tasks
get one more instance. None of the orchestration code changes.
