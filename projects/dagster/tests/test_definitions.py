from datetime import date

import dagster as dg
import pytest
from retail_pipeline import warehouse
from retail_pipeline.config import Settings

from retail_dagster.assets.dbt import dbt_resource, retail_dbt_assets
from retail_dagster.assets.ingestion import raw_asset_checks, raw_assets
from retail_dagster.assets.reports import daily_kpi_report
from retail_dagster.definitions import defs
from retail_dagster.resources import RetailResource

DAY = "2026-11-10"
RESOURCES = {"retail": RetailResource(), "dbt": dbt_resource}


def test_definitions_load() -> None:
    repo = defs.get_repository_def()
    assert repo.get_job("daily_ingestion")
    assert {s.name for s in repo.schedule_defs} == {"daily_ingestion_schedule"}
    keys = {k.to_user_string() for k in repo.asset_graph.get_all_asset_keys()}
    assert {"raw/raw_sales", "gold/mart_sales_analytics", "daily_kpi_report"} <= keys


def test_dbt_models_depend_on_raw_assets() -> None:
    graph = defs.get_repository_def().asset_graph
    parents = graph.get(dg.AssetKey(["bronze", "stg_sales"])).parent_keys
    assert dg.AssetKey(["raw", "raw_sales"]) in parents


def test_dbt_models_use_eager_automation() -> None:
    spec = next(s for s in retail_dbt_assets.specs if s.key == dg.AssetKey(["gold", "mart_inventory"]))
    assert spec.automation_condition is not None
    assert spec.group_name == "dbt_gold"
    assert spec.freshness_policy is not None


@pytest.mark.integration
def test_end_to_end_partition() -> None:
    ingest = dg.materialize([*raw_assets, *raw_asset_checks], partition_key=DAY, resources=RESOURCES)
    assert ingest.success
    check_evals = ingest.get_asset_check_evaluations()
    assert check_evals and all(e.passed for e in check_evals)

    dbt_run = dg.materialize([retail_dbt_assets], resources=RESOURCES)
    assert dbt_run.success

    report = dg.materialize([daily_kpi_report], partition_key=DAY, resources=RESOURCES)
    assert report.success
    meta = report.get_asset_materialization_events()[0].materialization.metadata
    assert meta["orders"].value > 0

    settings = Settings.from_env()
    assert (settings.reports_dir / f"kpi_{DAY}.md").exists()
    with warehouse.connect(settings.duckdb_path, read_only=True) as con:
        assert warehouse.row_count(con, "mart_sales_analytics", warehouse.GOLD_SCHEMA) > 0


@pytest.mark.integration
def test_single_run_backfill_handles_partition_ranges() -> None:
    sales = next(a for a in raw_assets if a.key == dg.AssetKey(["raw", "raw_sales"]))
    job = dg.Definitions(assets=[sales], resources=RESOURCES).get_implicit_global_asset_job_def()
    result = job.execute_in_process(
        tags={"dagster/asset_partition_range_start": "2026-11-01", "dagster/asset_partition_range_end": "2026-11-03"}
    )
    assert result.success
    with warehouse.connect(Settings.from_env().duckdb_path, read_only=True) as con:
        for d in (1, 2, 3):
            assert warehouse.row_count(con, "raw_sales", batch_date=date(2026, 11, d)) > 0
