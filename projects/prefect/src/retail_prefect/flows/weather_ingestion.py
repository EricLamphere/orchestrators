"""Showcase: fan-out ingestion from a real public API.

Demonstrates what Prefect is especially good at:
  * dynamic fan-out with .map() (one task per store, decided at runtime)
  * retries with backoff for a flaky network dependency
  * caching: re-running for the same store+day reuses the stored result
    instead of calling the API again
"""

from __future__ import annotations

from datetime import date, timedelta
from typing import Any

import httpx
from prefect import flow, task, unmapped
from prefect.cache_policies import INPUTS, TASK_SOURCE
from retail_pipeline import warehouse

from retail_prefect.common import default_batch_date, duckdb_slot, settings
from retail_prefect.hooks import write_failure_alert
from retail_prefect.weather import STORE_LOCATIONS, build_request, parse_response, upsert_weather

HTTP_TIMEOUT_SECONDS = 15.0


@task(
    retries=3,
    retry_delay_seconds=[2, 5, 15],
    # Cache key = the task's inputs + its source code. Change either and it re-fetches.
    cache_policy=INPUTS + TASK_SOURCE,
    # Recent days come from the *forecast* API and get revised, so keep the cache
    # short; a day later a re-run refetches (eventually from the archive API).
    cache_expiration=timedelta(hours=6),
    task_run_name="fetch-weather-{store_id}-{day}",
)
def fetch_weather(store_id: str, day: date) -> dict[str, Any]:
    location = STORE_LOCATIONS[store_id]
    url, params = build_request(location, day)
    response = httpx.get(url, params=params, timeout=HTTP_TIMEOUT_SECONDS)
    response.raise_for_status()
    return parse_response(location, day, response.json())


@task
def load_weather(rows: list[dict[str, Any]]) -> int:
    with duckdb_slot(), warehouse.connect(settings().duckdb_path) as con:
        return upsert_weather(con, rows)


@flow(name="weather-ingestion", on_failure=[write_failure_alert], log_prints=True)
def weather_ingestion(batch_date: date | None = None) -> int:
    day = default_batch_date(batch_date)
    rows = fetch_weather.map(list(STORE_LOCATIONS), unmapped(day)).result()
    loaded = load_weather(rows)
    print(f"Loaded weather for {loaded} stores on {day}")
    return loaded
