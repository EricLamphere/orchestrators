"""Long-running process that registers deployments and executes their runs.

`prefect serve`-style: no work pools or workers to set up. `task start` runs
this next to the Prefect server; `task stop` stops both.
"""

from __future__ import annotations

from prefect import serve
from prefect.events.schemas.deployment_triggers import DeploymentEventTrigger

from retail_prefect.common import GOLD_UPDATED_EVENT
from retail_prefect.flows.backfill import backfill
from retail_prefect.flows.daily_pipeline import daily_pipeline
from retail_prefect.flows.kpi_report import kpi_report
from retail_prefect.flows.weather_ingestion import weather_ingestion


def build_deployments() -> list:
    return [
        daily_pipeline.to_deployment(
            name="daily",
            cron="0 2 * * *",
            description="Extract + load yesterday's data, run checks, then dbt build.",
            tags=["core"],
        ),
        backfill.to_deployment(
            name="manual",
            description="Run the daily pipeline for a date range. Trigger it from the UI with parameters.",
            parameters={"start_date": "2026-11-01", "end_date": "2026-11-07"},
            tags=["core"],
        ),
        weather_ingestion.to_deployment(
            name="daily",
            cron="0 3 * * *",
            description="Fetch daily weather per store from Open-Meteo.",
            tags=["showcase"],
        ),
        kpi_report.to_deployment(
            name="on-gold-updated",
            description="Event-driven: runs whenever a pipeline emits retail.gold.updated.",
            triggers=[
                DeploymentEventTrigger(
                    expect={GOLD_UPDATED_EVENT},
                    # Jinja templating pulls values out of the triggering event.
                    parameters={"batch_date": "{{ event.payload.batch_date }}"},
                )
            ],
            tags=["core"],
        ),
    ]


def main() -> None:
    serve(*build_deployments())


if __name__ == "__main__":
    main()
