# Dagster project

The shared retail pipeline orchestrated with Dagster. Full guide: [docs/dagster.md](../../docs/dagster.md).

```bash
task start    # creates the virtualenv if needed, installs deps, starts the server → http://127.0.0.1:3000
task stop
task test
task --list   # everything else
```

`task ingest -- 2026-12-01` materializes the ingestion assets for one day.

Data for this project lives in `data/` (landing zone, `warehouse.duckdb`, reports, `alerts.log`).
