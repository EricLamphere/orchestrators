"""Open-Meteo client + loader for the weather showcase flow.

Open-Meteo is free and needs no API key. Only coordinates and dates are sent.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from types import MappingProxyType
from typing import Any

import duckdb
from retail_pipeline import warehouse


@dataclass(frozen=True)
class StoreLocation:
    store_id: str
    city: str
    latitude: float
    longitude: float


# Made-up mapping of the fake stores to real cities.
STORE_LOCATIONS: MappingProxyType[str, StoreLocation] = MappingProxyType(
    {
        "STORE-01": StoreLocation("STORE-01", "Boston", 42.36, -71.06),
        "STORE-02": StoreLocation("STORE-02", "Chicago", 41.88, -87.63),
        "STORE-03": StoreLocation("STORE-03", "Austin", 30.27, -97.74),
    }
)

FORECAST_URL = "https://api.open-meteo.com/v1/forecast"
ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
ARCHIVE_LAG_DAYS = 5  # the archive API trails real time by a few days
DAILY_FIELDS = ("temperature_2m_max", "temperature_2m_min", "precipitation_sum")
WEATHER_TABLE = "raw_weather"


class WeatherResponseError(ValueError):
    """The API answered, but not with what we expected."""


def build_request(location: StoreLocation, day: date, today: date | None = None) -> tuple[str, dict[str, Any]]:
    today = today or datetime.now(UTC).date()
    url = ARCHIVE_URL if day <= today - timedelta(days=ARCHIVE_LAG_DAYS) else FORECAST_URL
    params = {
        "latitude": location.latitude,
        "longitude": location.longitude,
        "start_date": day.isoformat(),
        "end_date": day.isoformat(),
        "daily": ",".join(DAILY_FIELDS),
        "timezone": "UTC",
    }
    return url, params


def parse_response(location: StoreLocation, day: date, payload: dict[str, Any]) -> dict[str, Any]:
    """Validate the JSON (never trust external data) and flatten it into one row."""
    daily = payload.get("daily")
    if not isinstance(daily, dict):
        raise WeatherResponseError(f"Missing 'daily' block for {location.store_id} on {day}: {payload!r:.200}")
    times = daily.get("time") or []
    if day.isoformat() not in times:
        raise WeatherResponseError(f"Response for {location.store_id} does not contain {day}")
    idx = times.index(day.isoformat())
    row: dict[str, Any] = {"store_id": location.store_id, "city": location.city, "weather_date": day}
    for field in DAILY_FIELDS:
        values = daily.get(field)
        if not isinstance(values, list) or len(values) <= idx:
            raise WeatherResponseError(f"Field {field!r} missing for {location.store_id} on {day}")
        row[field] = None if values[idx] is None else float(values[idx])
    return row


def upsert_weather(con: duckdb.DuckDBPyConnection, rows: list[dict[str, Any]]) -> int:
    table = warehouse.qualified(WEATHER_TABLE)
    con.execute(f'create schema if not exists "{warehouse.RAW_SCHEMA}"')
    con.execute(
        f"""create table if not exists {table} (
            store_id varchar, city varchar, weather_date date,
            temperature_2m_max double, temperature_2m_min double, precipitation_sum double,
            _loaded_at timestamp
        )"""
    )
    con.execute("begin transaction")
    try:
        for row in rows:
            con.execute(f"delete from {table} where store_id = ? and weather_date = ?", [row["store_id"], row["weather_date"]])
            con.execute(
                f"insert into {table} values (?, ?, ?, ?, ?, ?, cast(current_timestamp as timestamp))",
                [row["store_id"], row["city"], row["weather_date"], *(row[f] for f in DAILY_FIELDS)],
            )
        con.execute("commit")
    except Exception:
        con.execute("rollback")
        raise
    return len(rows)
