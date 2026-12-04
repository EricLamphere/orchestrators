"""Paths, pools, assets and Cosmos configuration shared by the retail DAGs."""

from __future__ import annotations

import os
from pathlib import Path

import pendulum
from airflow.sdk import Asset
from cosmos import ExecutionConfig, InvocationMode, LoadMode, ProfileConfig, ProjectConfig, RenderConfig
from retail_pipeline.config import Settings

PROJECT_DIR = Path(__file__).resolve().parents[2]  # projects/airflow
SETTINGS = Settings.from_env()

# dbt runs from its own virtualenv; see requirements-dbt.txt for why.
DBT_EXECUTABLE = Path(os.environ.get("RETAIL_DBT_EXECUTABLE", PROJECT_DIR / ".dbt-venv" / "bin" / "dbt"))

# Airflow *pool* with a single slot (created by `task start`). Every task that
# writes to DuckDB uses it, so they queue up instead of fighting over the lock.
DUCKDB_POOL = "duckdb"

START_DATE = pendulum.instance(
    pendulum.datetime(SETTINGS.start_date.year, SETTINGS.start_date.month, SETTINGS.start_date.day, tz="UTC")
)

# Produced by retail_daily when the gold marts are rebuilt; retail_kpi_report
# is scheduled on it (data-aware scheduling).
GOLD_MARTS_ASSET = Asset(name="retail_gold_marts", uri=f"file://{SETTINGS.duckdb_path}#main_gold")

DBT_ENV = SETTINGS.dbt_env()

dbt_project_config = ProjectConfig(dbt_project_path=SETTINGS.dbt_project_dir, env_vars=DBT_ENV)
dbt_profile_config = ProfileConfig(
    profile_name="duckdb_dbt",
    target_name="local",
    profiles_yml_filepath=SETTINGS.dbt_profiles_dir / "profiles.yml",
)
dbt_execution_config = ExecutionConfig(
    dbt_executable_path=DBT_EXECUTABLE,
    invocation_mode=InvocationMode.SUBPROCESS,  # call the separate venv's `dbt` binary
)
dbt_render_config = RenderConfig(
    # `dbt ls` discovers the models at DAG-parse time (Cosmos caches the result).
    load_method=LoadMode.DBT_LS,
    invocation_mode=InvocationMode.SUBPROCESS,
    dbt_executable_path=DBT_EXECUTABLE,
    dbt_deps=False,  # packages are installed once by `task setup`
    # Tests that span two models (e.g. relationships stg_sales -> stg_products)
    # get their own task that waits for BOTH models, instead of running right
    # after whichever parent Cosmos happens to attach them to.
    should_detach_multiple_parents_tests=True,
)
