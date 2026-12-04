"""
### retail_kpi_report

**Data-aware scheduling**: this DAG has no cron schedule. It runs whenever the
`retail_gold_marts` asset is updated by `retail_daily`, and reads the business
date from the asset event's `extra` payload.
"""

from __future__ import annotations

from datetime import date

from airflow.sdk import dag, task
from retail.config import DUCKDB_POOL, GOLD_MARTS_ASSET, SETTINGS, START_DATE
from retail_pipeline import reports, warehouse


class MissingBatchDateError(ValueError):
    pass


def batch_dates_from_events(events: list) -> list[date]:
    """Several upstream runs can be batched into one trigger (e.g. during catchup)."""
    dates = sorted({date.fromisoformat(e.extra["batch_date"]) for e in events if e.extra.get("batch_date")})
    if not dates:
        raise MissingBatchDateError("No asset event carried a batch_date")
    return dates


@dag(
    dag_id="retail_kpi_report",
    schedule=[GOLD_MARTS_ASSET],
    start_date=START_DATE,
    catchup=False,
    tags=["retail", "reporting"],
    doc_md=__doc__,
)
def retail_kpi_report():
    @task(pool=DUCKDB_POOL)
    def build_reports(triggering_asset_events=None) -> list[str]:
        days = batch_dates_from_events(list(triggering_asset_events[GOLD_MARTS_ASSET]))
        paths = []
        with warehouse.connect(SETTINGS.duckdb_path, read_only=True) as con:
            for day in days:
                report = reports.build_kpi_report(con, day)
                paths.append(str(reports.write_report(SETTINGS.reports_dir, report, "Airflow")))
        return paths

    build_reports()


retail_kpi_report()
