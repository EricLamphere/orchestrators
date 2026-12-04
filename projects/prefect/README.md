# Prefect project

The shared retail pipeline orchestrated with Prefect. Full guide: [docs/prefect.md](../../docs/prefect.md).

```bash
task start    # creates the virtualenv if needed, installs deps, starts the server → http://127.0.0.1:4200
task stop
task test
task --list   # everything else
```

`task run -- 2026-12-01`, `task weather -- 2026-12-01`, `task backfill -- 2026-11-01 2026-11-07` trigger deployments.

Data for this project lives in `data/` (landing zone, `warehouse.duckdb`, reports, `alerts.log`).
