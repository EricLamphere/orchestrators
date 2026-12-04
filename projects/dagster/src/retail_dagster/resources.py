"""Dagster resources: configurable objects injected into assets at run time."""


import os

import dagster as dg
from retail_pipeline.config import Settings


class RetailResource(dg.ConfigurableResource):
    """Hands assets the shared pipeline `Settings`.

    The values come from the environment variables the Taskfile sets
    (RETAIL_DATA_DIR, RETAIL_DUCKDB_PATH, ...). Wrapping them in a resource
    means tests can swap in a temp directory without touching the assets.
    """

    data_dir: str | None = None

    def settings(self) -> Settings:
        overrides = (
            {}
            if self.data_dir is None
            else {"RETAIL_DATA_DIR": self.data_dir, "RETAIL_DUCKDB_PATH": f"{self.data_dir}/warehouse.duckdb"}
        )
        return Settings.from_env({**os.environ, **overrides}).ensure_dirs()
