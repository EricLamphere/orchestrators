from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest

from retail_pipeline.config import Settings

DAY = date(2026, 11, 15)


_PIPELINE_ENV_VARS = (
    "RETAIL_DATA_DIR",
    "RETAIL_DUCKDB_PATH",
    "RETAIL_START_DATE",
    "RETAIL_FAILURE_RATE",
    "DBT_PROJECT_DIR",
    "DBT_PROFILES_DIR",
    "DUCKDB_PATH",
)


@pytest.fixture(autouse=True)
def _isolated_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Never let a caller's environment (e.g. a Taskfile) point tests at real data."""
    for name in _PIPELINE_ENV_VARS:
        monkeypatch.delenv(name, raising=False)


@pytest.fixture
def settings(tmp_path: Path) -> Settings:
    return Settings.from_env({"RETAIL_DATA_DIR": str(tmp_path / "data")}).ensure_dirs()


@pytest.fixture
def day() -> date:
    return DAY
