"""Configure an isolated Airflow + data environment before any DAG is imported."""

import os
import sys
import tempfile
from pathlib import Path

PROJECT_DIR = Path(__file__).resolve().parents[1]
_TMP = Path(tempfile.mkdtemp(prefix="retail-airflow-tests-"))

os.environ.update(
    {
        "AIRFLOW_HOME": str(_TMP / "airflow"),
        "AIRFLOW__CORE__DAGS_FOLDER": str(PROJECT_DIR / "dags"),
        "AIRFLOW__CORE__LOAD_EXAMPLES": "False",
        "AIRFLOW__CORE__UNIT_TEST_MODE": "True",
        "RETAIL_DATA_DIR": str(_TMP / "data"),
        "RETAIL_DUCKDB_PATH": str(_TMP / "data" / "warehouse.duckdb"),
        "DUCKDB_PATH": str(_TMP / "data" / "warehouse.duckdb"),
        "DBT_PROFILES_DIR": str(PROJECT_DIR.parents[1] / "shared" / "dbt"),
    }
)
# Airflow puts the dags/ folder on sys.path at runtime; mirror that here.
sys.path.insert(0, str(PROJECT_DIR / "dags"))

import subprocess  # noqa: E402

# Cosmos caches `dbt ls` output in Airflow Variables, so DAG parsing needs a
# metadata DB. Create a throwaway SQLite one for the test session.
subprocess.run([sys.executable, "-m", "airflow", "db", "migrate"], check=True, capture_output=True)
