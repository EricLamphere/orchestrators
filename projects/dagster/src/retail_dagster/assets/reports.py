"""A daily KPI report built from the gold marts."""


from datetime import date, timedelta

import dagster as dg
from dagster_dbt import get_asset_key_for_model
from retail_pipeline import reports, warehouse

from retail_dagster.assets.dbt import retail_dbt_assets
from retail_dagster.assets.ingestion import DUCKDB_POOL
from retail_dagster.partitions import daily_partitions
from retail_dagster.resources import RetailResource

GOLD_MARTS = ("mart_sales_analytics", "mart_web_analytics", "mart_inventory")


@dg.asset(
    deps=[get_asset_key_for_model([retail_dbt_assets], m) for m in GOLD_MARTS],
    partitions_def=daily_partitions,
    group_name="reporting",
    kinds={"markdown"},
    pool=DUCKDB_POOL,
    # eager() on a time-partitioned asset only targets the *latest* partition,
    # so new data refreshes today's report but never re-runs old ones.
    automation_condition=dg.AutomationCondition.eager(),
    freshness_policy=dg.FreshnessPolicy.time_window(fail_window=timedelta(hours=36), warn_window=timedelta(hours=26)),
)
def daily_kpi_report(context: dg.AssetExecutionContext, retail: RetailResource) -> dg.MaterializeResult:
    """Markdown KPI summary for one business day, written to data/reports/."""
    settings = retail.settings()
    day = date.fromisoformat(context.partition_key)
    with warehouse.connect(settings.duckdb_path, read_only=True) as con:
        report = reports.build_kpi_report(con, day)
    path = reports.write_report(settings.reports_dir, report, "Dagster")
    return dg.MaterializeResult(
        metadata={
            "path": dg.MetadataValue.path(str(path)),
            "orders": report.orders,
            "net_revenue": report.net_revenue,
            "preview": dg.MetadataValue.md(reports.render_markdown(report, "Dagster")),
        }
    )

