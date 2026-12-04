"""Event-driven flow: builds the KPI report whenever the gold marts are rebuilt.

It is *not* scheduled. serve.py attaches a DeploymentEventTrigger on the custom
`retail.gold.updated` event and passes the event's `batch_date` as a parameter.
Run it by hand without a date and it reports on the latest day in the mart.
"""

from __future__ import annotations

from datetime import date

from prefect import flow, task
from prefect.artifacts import create_markdown_artifact
from retail_pipeline import reports, warehouse

from retail_prefect.common import duckdb_slot, settings
from retail_prefect.hooks import write_failure_alert


class NoSalesDataError(RuntimeError):
    pass


@task
def latest_sales_date() -> date:
    with duckdb_slot(), warehouse.connect(settings().duckdb_path, read_only=True) as con:
        if not warehouse.table_exists(con, "mart_sales_analytics", warehouse.GOLD_SCHEMA):
            raise NoSalesDataError("mart_sales_analytics does not exist yet; run the daily pipeline first")
        latest = con.execute(f"select max(order_date) from {warehouse.GOLD_SCHEMA}.mart_sales_analytics").fetchone()[0]
    if latest is None:
        raise NoSalesDataError("mart_sales_analytics is empty")
    return latest


@task
def build_report(day: date) -> str:
    s = settings()
    with duckdb_slot(), warehouse.connect(s.duckdb_path, read_only=True) as con:
        report = reports.build_kpi_report(con, day)
    path = reports.write_report(s.reports_dir, report, "Prefect")
    create_markdown_artifact(key="daily-kpi-report", markdown=reports.render_markdown(report, "Prefect"))
    return str(path)


@flow(name="retail-kpi-report", on_failure=[write_failure_alert])
def kpi_report(batch_date: date | None = None) -> str:
    day = batch_date or latest_sales_date()
    return build_report(day)
