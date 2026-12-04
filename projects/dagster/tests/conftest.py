"""Point every setting at a throwaway directory *before* retail_dagster is imported.

Several modules read Settings at import time (partitions, the dbt project), so
the environment has to be in place first.
"""

import os
import tempfile
from pathlib import Path

_TMP = Path(tempfile.mkdtemp(prefix="retail-dagster-tests-"))
os.environ["RETAIL_DATA_DIR"] = str(_TMP)
os.environ["RETAIL_DUCKDB_PATH"] = str(_TMP / "warehouse.duckdb")
os.environ["DUCKDB_PATH"] = str(_TMP / "warehouse.duckdb")
os.environ["DBT_PROFILES_DIR"] = str(Path(__file__).resolve().parents[3] / "shared" / "dbt")
