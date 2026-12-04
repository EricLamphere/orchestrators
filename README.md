# orchestrators

A hands-on sandbox for learning **Dagster**, **Prefect** and **Airflow** by
building the *same* data pipeline three times, plus one showcase per tool that
plays to its strengths. Everything is free and open source and runs locally.

```
fake source system ──► landing zone (Parquet) ──► DuckDB raw ──► dbt (bronze → silver → gold) ──► KPI report
     (shared/)              per-project data/         main_raw       shared/dbt (your duckdb_dbt)
```

| Project | UI | What it adds beyond the core pipeline |
|---|---|---|
| [`projects/dagster`](projects/dagster) | http://127.0.0.1:3000 | dbt models as individual assets, daily partitions & single-run backfills, blocking asset checks, declarative automation, freshness policies |
| [`projects/prefect`](projects/prefect) | http://127.0.0.1:4200 | `.map()` fan-out, retries/backoff, caching, a real public API (Open-Meteo weather), event-triggered deployments, subflow backfills |
| [`projects/airflow`](projects/airflow) | http://127.0.0.1:8085 | `catchup` backfills by data interval, dynamic task mapping, sensors, pools, Cosmos (one task per dbt model), asset-triggered DAGs, Params forms |

## Quick start

Prerequisites: [uv](https://docs.astral.sh/uv/) and [Task](https://taskfile.dev) (`brew install uv go-task`).

```bash
cd projects/dagster && task start     # creates .venv on first run, then starts the UI
cd projects/prefect && task start
cd projects/airflow && task start

task stop                             # in any project folder
```

Or from the repo root: `task start`, `task stop`, `task status`, `task test`.
`task --list` shows everything.

## Layout

```
orchestrators/
├── Taskfile.yml            root tasks (start/stop/test all, query a warehouse, run dbt)
├── scripts/service.sh      tiny background-process manager used by every `task start/stop`
├── shared/
│   ├── src/retail_pipeline orchestrator-agnostic Python: data generator, loader, checks, report
│   └── dbt/                copy of ../dbt_projects/duckdb_dbt, adapted to read orchestrator-loaded data
├── projects/
│   ├── dagster/            own .venv, Taskfile, tests
│   ├── prefect/            own .venv, Taskfile, tests
│   └── airflow/            own .venv (+ .dbt-venv), Taskfile, tests
└── docs/                   start at docs/README.md
```

## Docs

Start with **[docs/README.md](docs/README.md)**. It suggests a reading order and
links to per-tool guides ([Dagster](docs/dagster.md), [Prefect](docs/prefect.md),
[Airflow](docs/airflow.md)), a [side-by-side comparison](docs/comparison.md),
[exercises](docs/exercises.md) and [troubleshooting](docs/troubleshooting.md).
