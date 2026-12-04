from datetime import date

import httpx
import pytest
import respx
from retail_pipeline import warehouse
from retail_pipeline.config import Settings

from retail_prefect.flows.weather_ingestion import weather_ingestion
from retail_prefect.weather import (
    ARCHIVE_URL,
    FORECAST_URL,
    STORE_LOCATIONS,
    WeatherResponseError,
    build_request,
    parse_response,
)

DAY = date(2026, 11, 10)
BOSTON = STORE_LOCATIONS["STORE-01"]


def _payload(day: date) -> dict:
    return {
        "daily": {
            "time": [day.isoformat()],
            "temperature_2m_max": [12.5],
            "temperature_2m_min": [3.1],
            "precipitation_sum": [None],
        }
    }


def test_build_request_picks_archive_for_old_dates() -> None:
    assert build_request(BOSTON, date(2026, 1, 1), today=date(2026, 12, 1))[0] == ARCHIVE_URL
    url, params = build_request(BOSTON, date(2026, 11, 30), today=date(2026, 12, 1))
    assert url == FORECAST_URL and params["start_date"] == "2026-11-30"


def test_parse_response_flattens_and_validates() -> None:
    row = parse_response(BOSTON, DAY, _payload(DAY))
    assert row["temperature_2m_max"] == 12.5 and row["precipitation_sum"] is None
    with pytest.raises(WeatherResponseError):
        parse_response(BOSTON, DAY, {"error": True})
    with pytest.raises(WeatherResponseError):
        parse_response(BOSTON, DAY, _payload(date(2026, 1, 1)))
    broken = _payload(DAY)
    del broken["daily"]["precipitation_sum"]
    with pytest.raises(WeatherResponseError):
        parse_response(BOSTON, DAY, broken)


def test_weather_flow_loads_one_row_per_store(respx_mock: respx.MockRouter) -> None:
    respx_mock.route(host="127.0.0.1").pass_through()  # let Prefect talk to its own test API
    respx_mock.get(url__startswith=ARCHIVE_URL).mock(return_value=httpx.Response(200, json=_payload(DAY)))
    respx_mock.get(url__startswith=FORECAST_URL).mock(return_value=httpx.Response(200, json=_payload(DAY)))
    assert weather_ingestion(batch_date=DAY) == len(STORE_LOCATIONS)
    assert weather_ingestion(batch_date=DAY) == len(STORE_LOCATIONS)  # idempotent upsert (and cached fetches)
    with warehouse.connect(Settings.from_env().duckdb_path, read_only=True) as con:
        assert warehouse.row_count(con, "raw_weather") == len(STORE_LOCATIONS)
