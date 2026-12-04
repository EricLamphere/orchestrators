from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest

from retail_pipeline.config import DEFAULT_DBT_PROJECT_DIR, ConfigError, Settings


def test_defaults_derive_from_data_dir(tmp_path: Path) -> None:
    s = Settings.from_env({"RETAIL_DATA_DIR": str(tmp_path)})
    assert s.duckdb_path == tmp_path.resolve() / "warehouse.duckdb"
    assert s.landing_dir == tmp_path.resolve() / "landing"
    assert s.dbt_project_dir == DEFAULT_DBT_PROJECT_DIR
    assert s.failure_rate == 0.0


def test_overrides(tmp_path: Path) -> None:
    s = Settings.from_env(
        {
            "RETAIL_DATA_DIR": str(tmp_path),
            "RETAIL_DUCKDB_PATH": str(tmp_path / "x.duckdb"),
            "RETAIL_START_DATE": "2026-10-01",
            "RETAIL_FAILURE_RATE": "0.25",
        }
    )
    assert s.start_date == date(2026, 10, 1)
    assert s.failure_rate == 0.25
    assert s.dbt_env()["DUCKDB_PATH"].endswith("x.duckdb")


@pytest.mark.parametrize(
    "env",
    [{"RETAIL_FAILURE_RATE": "abc"}, {"RETAIL_FAILURE_RATE": "1.5"}, {"RETAIL_START_DATE": "12/01/2026"}],
)
def test_invalid_values_raise(env: dict[str, str]) -> None:
    with pytest.raises(ConfigError):
        Settings.from_env(env)


def test_ensure_dirs_creates_folders(tmp_path: Path) -> None:
    s = Settings.from_env({"RETAIL_DATA_DIR": str(tmp_path / "d")}).ensure_dirs()
    assert s.landing_dir.is_dir() and s.reports_dir.is_dir()
