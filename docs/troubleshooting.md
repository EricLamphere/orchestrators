# Troubleshooting

## General

**`task start` says the port is in use.**
Something else is listening there. The message names the process. Stop it, or
use another port: `DAGSTER_PORT=3001 task start`, `PREFECT_PORT=4201 task start`,
`AIRFLOW_PORT=9090 task start`. (Use the same variable for `task stop`. The
ports only matter for start-up checks and URLs.)

**A service "exited immediately".**
`task start` prints the last log lines. Full logs are in `.run/<service>.log`
inside the project (`task logs` follows them).

**A stale pid file / "already running" when it isn't.**
`scripts/service.sh` checks the pid is alive, so a stale file is ignored. To
reset by hand: `rm -rf .run` in the project.

**Processes left behind after a crash.**
`task stop` signals the whole process group. If something survived, find it
with `lsof -nP -iTCP:<port> -sTCP:LISTEN` and stop it.

**Start over completely.**
`task clean` in a project deletes its `data/` and run history (it asks first).
Virtualenvs stay. Delete `.venv` (and `.dbt-venv` for Airflow) to rebuild them.

## DuckDB

**`Could not set lock on file ... warehouse.duckdb`.**
Another *process* has the file open read-write. Usual suspects:
- a DuckDB CLI, notebook or `task query` session left open on the same file;
- two orchestrator processes sharing a file (each project should have its own;
  check `RETAIL_DUCKDB_PATH`).
`warehouse.connect()` retries with backoff for ~1 minute before failing.

**`Can't open a connection to same database file with a different configuration`.**
The same process already has the file open with different settings (e.g.
read-write via dbt, then read-only). `warehouse.connect()` handles this; if you
write your own `duckdb.connect`, reuse one mode per process.

## dbt

**`Env var required but not provided: 'DUCKDB_PATH'`.**
You ran dbt outside a Taskfile. Use `task dbt -- <project> <args>` from the repo
root, or export `DUCKDB_PATH` and `DBT_PROFILES_DIR=shared/dbt` yourself.

**`dbt_packages` missing / `dbt_utils` not found.**
`task setup` runs `dbt deps` if `shared/dbt/dbt_packages` is missing (needs
network). Or run it yourself:
`cd shared && uv run --with dbt-duckdb dbt deps --project-dir dbt`.

**Backfilled days don't appear in the marts.**
`int_sales_enriched` is incremental on `loaded_at`, so re-loaded days are
picked up on the next dbt run. If you change the model logic, run a full
refresh: `task dbt -- <project> build --full-refresh` (or the Airflow
`retail_dbt_maintenance` DAG).

## Dagster

- **A backfill sits at 0% / nothing launches / sensors and schedules stop
  ticking.** Check the daemon: *Deployment → Daemons*. If every daemon's last
  heartbeat is stuck at the same time, the daemon is hung. We hit a deadlock
  in **SQLite 3.51.0**, the Homebrew `sqlite` that Homebrew's Python links
  against. All daemon threads blocked in SQLite's file-locking code. Fix:
  the projects now set `python-preference = "only-managed"` (Airflow:
  `uv venv --managed-python`), so venvs use uv's own CPython builds, which bundle
  a newer SQLite. If an older `.venv` still exists, delete it and run `task start`
  to rebuild. Check with
  `.venv/bin/python -c "import sqlite3; print(sqlite3.sqlite_version)"`.
  (`brew upgrade sqlite` also fixes Homebrew's Python.) Backfills requested
  while the daemon was hung are picked up automatically once it's healthy.
- **dbt never runs after ingestion.** Check *Automation → retail_automation*
  is running and look at its evaluations. Eager conditions only react to
  updates that happen *after* the sensor starts evaluating.
- **"Cannot annotate `context` parameter…"**: remove
  `from __future__ import annotations` from that module.
- **Changes to Python code don't show up.** Click *Reload definitions*
  (Deployment → code location) or `task restart`.

## Prefect

- **Runs stay "Scheduled" / "Late".** The serve process isn't running:
  `task status`, `task logs`. It must be started by `task start` so it has the
  right environment.
- **The KPI report didn't trigger.** Check *Event feed* for a
  `retail.gold.updated` event. It's only emitted after dbt succeeds, so a
  failed run, or a backfill subflow (which skips dbt), won't trigger a report.
- **A renamed or removed deployment still runs.** `serve()` registers
  deployments but never deletes old ones from the server. Remove leftovers with
  `uv run prefect deployment ls` / `uv run prefect deployment delete <flow>/<name>`
  (with the Taskfile env, e.g. via `task` or by exporting `PREFECT_API_URL`).
- **Weather flow fails.** It needs internet access to `open-meteo.com`. The
  task retries 3 times; the error appears on the `fetch-weather-*` task run.
- **"Concurrency limit duckdb not found" warning.** Run `task start` (it creates
  the limit), or create it yourself:
  `uv run prefect global-concurrency-limit create duckdb --limit 1`.

## Airflow

- **`FileNotFoundError: 'airflow'` in `.run/airflow.log`.** `standalone`
  couldn't find the `airflow` executable; the venv's `bin` must be on `PATH`
  (the Taskfile does this, so make sure you used `task start`).
- **DAG import errors.** `task dags` lists them. Or run `task test`; the
  integrity test prints the traceback.
- **New DAG file not showing up.** The DAG processor rescans every 30s. Check
  `.airflowignore` isn't excluding it.
- **Tasks stuck in "scheduled".** Probably waiting for the 1-slot `duckdb`
  pool (*Admin → Pools*) while another task holds it. Expected during catchup.
- **CLI commands talk to the wrong Airflow.** Airflow CLI commands need
  `AIRFLOW_HOME=projects/airflow/.airflow`. Run them through `task` or export it.
- **macOS crashes in forked processes** (`objc[...]: +[__NSCFConstantString initialize]`).
  The Taskfile sets `OBJC_DISABLE_INITIALIZE_FORK_SAFETY=YES`. Keep it if you
  run Airflow another way.
