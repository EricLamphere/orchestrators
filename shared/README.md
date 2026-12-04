# shared

Orchestrator-agnostic code used by all three projects.

- `src/retail_pipeline/`: the Python package (`retail-pipeline`), installed
  *editable* into each project's virtualenv. See [docs/architecture.md](../docs/architecture.md).
- `dbt/`: the dbt project (a copy of `../dbt_projects/duckdb_dbt`, adapted to
  read data loaded by the orchestrators) plus a shared `profiles.yml`.
- `tests/`: unit and integration tests for the package (`uv run pytest`, or `task shared:test` from the repo root).

Run steps without any orchestrator:

```bash
cd shared
RETAIL_DATA_DIR=/tmp/retail uv run retail-pipeline extract --date 2026-12-01
RETAIL_DATA_DIR=/tmp/retail uv run retail-pipeline load    --date 2026-12-01
```
