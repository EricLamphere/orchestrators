"""The Dagster code location: everything Dagster knows about lives here.

`dagster dev -m retail_dagster.definitions` loads this module and looks for the
top-level `defs` object.
"""


import dagster as dg

from retail_dagster.assets.dbt import dbt_resource, retail_dbt_assets
from retail_dagster.assets.ingestion import raw_asset_checks, raw_assets
from retail_dagster.assets.reports import daily_kpi_report
from retail_dagster.automation.schedules import daily_ingestion_job, daily_ingestion_schedule
from retail_dagster.automation.sensors import alert_on_run_failure, automation_sensor
from retail_dagster.resources import RetailResource

defs = dg.Definitions(
    assets=[*raw_assets, retail_dbt_assets, daily_kpi_report],
    asset_checks=raw_asset_checks,
    jobs=[daily_ingestion_job],
    schedules=[daily_ingestion_schedule],
    sensors=[alert_on_run_failure, automation_sensor],
    resources={
        "retail": RetailResource(),
        "dbt": dbt_resource,
    },
)
