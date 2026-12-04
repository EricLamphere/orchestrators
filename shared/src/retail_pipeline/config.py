"""Runtime configuration, read from environment variables.

Every orchestrator project sets these variables in its Taskfile so that each one
gets its own data directory and DuckDB file. Nothing here knows which
orchestrator is calling it.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date
from pathlib import Path

# shared/src/retail_pipeline/config.py -> shared/
SHARED_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_DBT_PROJECT_DIR = SHARED_ROOT / "dbt"
DEFAULT_START_DATE = date(2026, 11, 1)

ENV_DATA_DIR = "RETAIL_DATA_DIR"
ENV_DUCKDB_PATH = "RETAIL_DUCKDB_PATH"
ENV_START_DATE = "RETAIL_START_DATE"
ENV_FAILURE_RATE = "RETAIL_FAILURE_RATE"
ENV_DBT_PROJECT_DIR = "DBT_PROJECT_DIR"
ENV_DBT_PROFILES_DIR = "DBT_PROFILES_DIR"


class ConfigError(ValueError):
    """Raised when an environment variable holds an invalid value."""


@dataclass(frozen=True)
class Settings:
    """Immutable bundle of paths and knobs used by the pipeline."""

    data_dir: Path
    duckdb_path: Path
    dbt_project_dir: Path
    dbt_profiles_dir: Path
    start_date: date
    failure_rate: float

    @property
    def landing_dir(self) -> Path:
        return self.data_dir / "landing"

    @property
    def reports_dir(self) -> Path:
        return self.data_dir / "reports"

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> Settings:
        env = os.environ if env is None else env
        data_dir = Path(env.get(ENV_DATA_DIR, Path.cwd() / "data")).resolve()
        dbt_project_dir = Path(env.get(ENV_DBT_PROJECT_DIR, DEFAULT_DBT_PROJECT_DIR)).resolve()
        return cls(
            data_dir=data_dir,
            duckdb_path=Path(env.get(ENV_DUCKDB_PATH, data_dir / "warehouse.duckdb")).resolve(),
            dbt_project_dir=dbt_project_dir,
            dbt_profiles_dir=Path(env.get(ENV_DBT_PROFILES_DIR, dbt_project_dir)).resolve(),
            start_date=_parse_date(env.get(ENV_START_DATE), DEFAULT_START_DATE, ENV_START_DATE),
            failure_rate=_parse_rate(env.get(ENV_FAILURE_RATE, "0")),
        )

    def dbt_env(self) -> dict[str, str]:
        """Environment variables dbt needs to find the profile and the warehouse."""
        return {
            "DUCKDB_PATH": str(self.duckdb_path),
            "DBT_PROFILES_DIR": str(self.dbt_profiles_dir),
            "DBT_PROJECT_DIR": str(self.dbt_project_dir),
        }

    def ensure_dirs(self) -> Settings:
        for path in (self.data_dir, self.landing_dir, self.reports_dir, self.duckdb_path.parent):
            path.mkdir(parents=True, exist_ok=True)
        return self


def _parse_date(raw: str | None, default: date, name: str) -> date:
    if not raw:
        return default
    try:
        return date.fromisoformat(raw)
    except ValueError as exc:
        raise ConfigError(f"{name} must be an ISO date (YYYY-MM-DD), got {raw!r}") from exc


def _parse_rate(raw: str) -> float:
    try:
        rate = float(raw)
    except ValueError as exc:
        raise ConfigError(f"{ENV_FAILURE_RATE} must be a number, got {raw!r}") from exc
    if not 0.0 <= rate <= 1.0:
        raise ConfigError(f"{ENV_FAILURE_RATE} must be between 0 and 1, got {rate}")
    return rate
