"""Isolate every test session: temp data dir, temp Prefect home, temp Prefect API."""

import os
import tempfile
from pathlib import Path

import pytest

_TMP = Path(tempfile.mkdtemp(prefix="retail-prefect-tests-"))
os.environ["RETAIL_DATA_DIR"] = str(_TMP / "data")
os.environ["RETAIL_DUCKDB_PATH"] = str(_TMP / "data" / "warehouse.duckdb")
os.environ["DUCKDB_PATH"] = str(_TMP / "data" / "warehouse.duckdb")
os.environ["DBT_PROFILES_DIR"] = str(Path(__file__).resolve().parents[3] / "shared" / "dbt")
os.environ["PREFECT_HOME"] = str(_TMP / "prefect")

from prefect.testing.utilities import prefect_test_harness  # noqa: E402


@pytest.fixture(autouse=True, scope="session")
def prefect_harness():
    with prefect_test_harness(server_startup_timeout=120):
        yield


@pytest.fixture
def data_dir() -> Path:
    return Path(os.environ["RETAIL_DATA_DIR"])
