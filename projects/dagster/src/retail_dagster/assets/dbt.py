"""The dbt project, exposed as Dagster assets.

dagster-dbt reads dbt's manifest.json and turns every model into its own
asset (and every dbt test into an asset check). That per-model visibility is
the headline reason teams pick Dagster for dbt-heavy stacks.
"""


from collections.abc import Iterator, Mapping
from datetime import timedelta
from typing import Any

import dagster as dg
from dagster_dbt import DagsterDbtTranslator, DbtCliResource, DbtProject, dbt_assets
from retail_pipeline.config import Settings

from retail_dagster.assets.ingestion import DUCKDB_POOL

_settings = Settings.from_env()

# eager() normally refuses to run while ANY upstream partition is missing. An
# unpartitioned dbt model depends on *every* daily raw partition, so a single
# un-backfilled day would block it forever. Dropping that sub-condition lets
# dbt run on whatever days have been loaded so far.
DBT_AUTOMATION = dg.AutomationCondition.eager().without(~dg.AutomationCondition.any_deps_missing())

GOLD_FRESHNESS = dg.FreshnessPolicy.time_window(fail_window=timedelta(hours=36), warn_window=timedelta(hours=26))

dbt_project = DbtProject(
    project_dir=_settings.dbt_project_dir,
    profiles_dir=_settings.dbt_profiles_dir,
    # Keep Dagster's dbt artifacts out of the shared dbt folder so the three
    # orchestrators never overwrite each other's target/ directory.
    target_path=_settings.data_dir / "dbt-target",
    install_deps=False,  # `task setup` runs `dbt deps` once
)
# Under `dagster dev` this re-parses the project on every code reload,
# so edits to .sql files show up in the UI without a restart.
dbt_project.prepare_if_dev()
if not dbt_project.manifest_path.exists():
    # Outside `dagster dev` (tests, `dagster asset materialize`, ...) we still need a manifest.
    dbt_project.preparer.prepare(dbt_project)


class RetailDbtTranslator(DagsterDbtTranslator):
    """Customises how dbt nodes become assets."""

    def get_asset_spec(self, manifest: Mapping[str, Any], unique_id: str, project: DbtProject | None) -> dg.AssetSpec:
        spec = super().get_asset_spec(manifest, unique_id, project)
        node = manifest["nodes"].get(unique_id, {})
        if node.get("resource_type") != "model":
            return spec
        layer = node["fqn"][1] if len(node.get("fqn", [])) > 2 else "dbt"
        return spec.replace_attributes(
            group_name=f"dbt_{layer}",
            # Declarative automation: rebuild a model whenever something upstream
            # was updated (and upstream checks passed). No schedule needed.
            automation_condition=DBT_AUTOMATION,
            # Gold marts feed dashboards, so flag them in the UI if they go stale.
            freshness_policy=GOLD_FRESHNESS if layer == "gold" else None,
        )


@dbt_assets(
    manifest=dbt_project.manifest_path,
    project=dbt_project,
    dagster_dbt_translator=RetailDbtTranslator(),
    pool=DUCKDB_POOL,
)
def retail_dbt_assets(context: dg.AssetExecutionContext, dbt: DbtCliResource) -> Iterator[Any]:
    # `build` = run + test, in DAG order. Dagster passes `--select` for whichever
    # subset of models this run actually targets.
    yield from dbt.cli(["build"], context=context).stream()


dbt_resource = DbtCliResource(project_dir=dbt_project)
