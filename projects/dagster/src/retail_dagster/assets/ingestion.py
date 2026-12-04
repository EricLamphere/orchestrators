"""Raw-layer assets: one daily-partitioned asset per dataset.

Each asset extracts a day of data to the landing zone and merges it into
DuckDB. The asset keys (`raw/raw_sales`, ...) deliberately match how
dagster-dbt names dbt *sources*, so Dagster draws lineage from these assets
straight into the dbt models with zero extra wiring.
"""


from datetime import date

import dagster as dg
from retail_pipeline import pipeline, quality, warehouse
from retail_pipeline.datasets import DATASETS, Dataset

from retail_dagster.partitions import daily_partitions
from retail_dagster.resources import RetailResource

INGESTION_GROUP = "ingestion"
DUCKDB_POOL = "duckdb"  # limited to 1 concurrent op in .dagster/dagster.yaml


def raw_asset_key(dataset: Dataset) -> dg.AssetKey:
    return dg.AssetKey(["raw", dataset.table])


def build_raw_asset(dataset: Dataset) -> dg.AssetsDefinition:
    @dg.asset(
        key=raw_asset_key(dataset),
        description=f"Daily batches of `{dataset.name}` loaded into main_raw.{dataset.table} ({dataset.strategy}).",
        group_name=INGESTION_GROUP,
        partitions_def=daily_partitions,
        # A backfill of N days runs as ONE run that loops over the partition keys,
        # instead of N separate runs. Try removing this and compare in the UI.
        backfill_policy=dg.BackfillPolicy.single_run(),
        retry_policy=dg.RetryPolicy(max_retries=3, delay=2, backoff=dg.Backoff.EXPONENTIAL),
        kinds={"duckdb", "parquet"},
        pool=DUCKDB_POOL,
    )
    def _raw_asset(context: dg.AssetExecutionContext, retail: RetailResource) -> dg.MaterializeResult:
        settings = retail.settings()
        rows_by_day: dict[str, int] = {}
        for key in context.partition_keys:
            day = date.fromisoformat(key)
            pipeline.extract(dataset.name, day, settings)
            rows_by_day[key] = pipeline.load(dataset.name, day, settings).rows
            context.log.info("Loaded %s rows of %s for %s", rows_by_day[key], dataset.name, key)
        return dg.MaterializeResult(
            metadata={
                "rows_loaded": sum(rows_by_day.values()),
                "partitions": len(rows_by_day),
                "table": f"main_raw.{dataset.table}",
            }
        )

    return _raw_asset


def build_raw_checks(dataset: Dataset) -> list[dg.AssetChecksDefinition]:
    """Blocking checks: if they fail, declarative automation will not run dbt downstream."""
    key = raw_asset_key(dataset)

    def _make(check_name: str, fn) -> dg.AssetChecksDefinition:  # noqa: ANN001
        # pool: even read-only opens fail while another process holds DuckDB's write lock.
        @dg.asset_check(asset=key, name=check_name, blocking=True, description=fn.__doc__, pool=DUCKDB_POOL)
        def _check(retail: RetailResource) -> dg.AssetCheckResult:
            with warehouse.connect(retail.settings().duckdb_path, read_only=True) as con:
                result = fn(con, dataset)
            return dg.AssetCheckResult(passed=result.passed, metadata={"detail": result.detail})

        return _check

    return [
        _make("keys_not_null", quality.check_no_null_keys),
        _make("keys_unique", quality.check_keys_unique),
    ]


raw_assets = [build_raw_asset(d) for d in DATASETS.values()]
raw_asset_checks = [check for d in DATASETS.values() for check in build_raw_checks(d)]
