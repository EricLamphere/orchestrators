# Exercises

Graded from "poke at it" (★) to "build something new" (★★★). Most have an
equivalent in each tool. Doing the same exercise in all three is the fastest
way to feel the differences.

## Warm-ups (all tools)

- ★ Start a tool, run one day, find the KPI report in `data/reports/`, and
  query the warehouse: `task query P=<tool> -- "select * from main_gold.mart_web_analytics limit 5"`.
- ★ Set `RETAIL_FAILURE_RATE=0.5` and restart. Find where the UI shows retries.
  How many attempts did it take? Where is the backoff configured?
- ★ Run the same day twice. Confirm the row counts don't double (idempotency).
  Which code guarantees that? (Hint: `warehouse.load_batch`.)
- ★★ Break a dbt model on purpose (e.g. typo a column in `stg_sales.sql`). How
  does each tool surface the error? How quickly can you get from the UI to the
  failing SQL?

## Dagster

- ★ Backfill `2026-11-01…2026-11-14` for the `ingestion` group. Then remove
  `BackfillPolicy.single_run()` and do it again. Compare run counts and total time.
- ★★ Add a non-blocking asset check that warns if a day has fewer than 10
  orders. Make it fail by temporarily changing the generator's volume.
- ★★ Add a `top_categories` asset downstream of `mart_sales_analytics` (see
  the example in [dagster.md](dagster.md#add-a-new-asset)) with
  `AutomationCondition.eager()`. Watch it update automatically after ingestion.
- ★★ Change `DBT_AUTOMATION` to `AutomationCondition.on_cron("0 6 * * *")` so dbt
  runs at most once a day, after all of the night's ingestion.
- ★★★ Partition the dbt assets by day: pass the partition date to dbt with
  `--vars` and use it in `int_sales_enriched` instead of the incremental filter.
- ★★★ Write a sensor that watches an `inbox/` folder for CSV files and launches
  the ingestion job with a `run_key` per file.

## Prefect

- ★ Run `weather-ingestion` twice for the same date and confirm the second run's
  fetch tasks are **Cached**. Then edit `fetch_weather` (even a comment) and
  confirm it re-fetches. Why? (Hint: `TASK_SOURCE`.)
- ★★ Add a `timeout_seconds=` to `fetch_weather` and simulate a slow API with
  `time.sleep`. What state does the task end in?
- ★★ Add an automation (UI: *Automations → New*) that sends a notification or
  runs a deployment when any flow run fails.
- ★★ Make `backfill` run its days concurrently with `daily_pipeline` as tasks
  or with `.submit()` on a task wrapper. How does the `duckdb` concurrency
  limit affect the timing?
- ★★★ Replace `serve()` with a process work pool and worker
  (`prefect work-pool create`, `prefect worker start`, `.deploy()`).
- ★★★ Join `raw_weather` into the dbt project: add a source, a `stg_weather`
  model and a `mart_sales_by_weather` model, then run the weather flow before
  the daily pipeline.

## Airflow

- ★ Unpause `retail_daily` and watch `catchup` process every day since
  `RETAIL_START_DATE`. Then pause it, clear one past day's `load` task with
  downstream, and watch just that slice re-run.
- ★ Trigger `retail_dbt_maintenance` with `full_refresh=true`. Look at the
  rendered command in the task's *Rendered Template* tab.
- ★★ Add `sla`/deadline alerting or an `on_failure_callback` that writes to
  `data/alerts.log` (mirror the Dagster/Prefect alert hooks).
- ★★ Switch Cosmos to `TestBehavior.BUILD` and compare the graph and run time.
- ★★ Add a second asset, e.g. `retail_raw_layer`, emitted by `check_raw`, and a
  DAG scheduled on `(retail_raw_layer & retail_gold_marts)`.
- ★★★ Generate a dbt `manifest.json` in `task setup` and switch Cosmos to
  `LoadMode.DBT_MANIFEST`. Measure DAG parse time before and after
  (`airflow dags report`).
- ★★★ Port Prefect's weather flow to Airflow using dynamic task mapping and
  `HttpOperator` (or `@task` + `httpx`). Compare the retry and caching story.

## Cross-tool challenges

- ★★ Add a sixth dataset (e.g. `returns`) to `shared/` following
  [architecture.md](architecture.md#adding-a-dataset-touches-every-project).
  Restart all three tools. What did you have to change in each orchestrator?
  (Ideally: nothing.)
- ★★★ Point all three at a shared Postgres (via Docker) instead of DuckDB, so
  you can drop the single-writer workarounds. Which tool needed the most changes?
- ★★★ Write a short `COMPARISON-NOTES.md` from your own experience. Which tool
  would you pick for your current team and why?
