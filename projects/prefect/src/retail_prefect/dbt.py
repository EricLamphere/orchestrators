"""Running dbt from Prefect with prefect-dbt's PrefectDbtRunner.

PrefectDbtRunner invokes dbt in-process and turns every dbt node into its own
Prefect task run (and Prefect asset), so the UI shows each model's status,
duration and logs individually, not one opaque `dbt build` blob.
"""

from __future__ import annotations

from collections.abc import Sequence

from prefect_dbt import PrefectDbtRunner, PrefectDbtSettings

from retail_prefect.common import duckdb_slot, settings


def run_dbt(args: Sequence[str] = ("build",)) -> None:
    """Must be called from inside a flow. Raises if any dbt node fails."""
    s = settings()
    dbt_settings = PrefectDbtSettings(
        project_dir=s.dbt_project_dir,
        profiles_dir=s.dbt_profiles_dir,
        target_path=s.data_dir / "dbt-target",  # per-orchestrator, never shared
    )
    with duckdb_slot():
        PrefectDbtRunner(settings=dbt_settings, raise_on_failure=True).invoke(list(args))
