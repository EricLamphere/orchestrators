# Airflow project

The shared retail pipeline orchestrated with Airflow. Full guide: [docs/airflow.md](../../docs/airflow.md).

```bash
task start    # creates the virtualenv if needed, installs deps, starts the server → http://127.0.0.1:8085
task stop
task test
task --list   # everything else
```

`task unpause` starts catchup; `task trigger -- 2026-12-01` and `task backfill -- 2026-11-01 2026-11-07` run specific days.

Data for this project lives in `data/` (landing zone, `warehouse.duckdb`, reports, `alerts.log`).
