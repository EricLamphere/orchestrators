"""Backfills in Prefect are just a parent flow looping over dates.

Each day runs as a *subflow* (its own flow run, visible in the UI under the
parent). dbt runs once at the end instead of once per day.
"""

from __future__ import annotations

from datetime import date, timedelta

from prefect import flow

from retail_prefect.common import emit_gold_updated
from retail_prefect.dbt import run_dbt
from retail_prefect.flows.daily_pipeline import daily_pipeline
from retail_prefect.hooks import write_failure_alert


class InvalidDateRangeError(ValueError):
    pass


def date_range(start: date, end: date) -> list[date]:
    if end < start:
        raise InvalidDateRangeError(f"end_date {end} is before start_date {start}")
    return [start + timedelta(days=i) for i in range((end - start).days + 1)]


@flow(name="retail-backfill", on_failure=[write_failure_alert])
def backfill(start_date: date, end_date: date, run_dbt_build: bool = True) -> int:
    days = date_range(start_date, end_date)
    for day in days:
        daily_pipeline(batch_date=day, run_dbt_build=False)
    if run_dbt_build:
        run_dbt(["build"])
        emit_gold_updated(days[-1])
    return len(days)
