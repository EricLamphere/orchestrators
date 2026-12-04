"""
### retail_dbt_maintenance

Manually-triggered DAG with a **Params** form: choose a dbt command and
whether to `--full-refresh` incremental models. Trigger it from the UI with
"Trigger DAG w/ config" to see the generated form.
"""

from __future__ import annotations

import shlex

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import Param, dag
from retail.config import DBT_ENV, DBT_EXECUTABLE, DUCKDB_POOL, SETTINGS, START_DATE

def _q(path: object) -> str:
    return shlex.quote(str(path))


DBT_COMMAND = (
    f"{_q(DBT_EXECUTABLE)} {{{{ params.command }}}} "
    f"--project-dir {_q(SETTINGS.dbt_project_dir)} --profiles-dir {_q(SETTINGS.dbt_profiles_dir)} "
    f"--target-path {_q(SETTINGS.data_dir / 'dbt-target')} --log-path {_q(SETTINGS.data_dir / 'dbt-logs')} "
    "{{ '--full-refresh' if params.full_refresh and params.command in ('build', 'run') else '' }}"
)


@dag(
    dag_id="retail_dbt_maintenance",
    schedule=None,
    start_date=START_DATE,
    catchup=False,
    tags=["retail", "dbt", "manual"],
    doc_md=__doc__,
    params={
        "command": Param("build", enum=["build", "run", "test", "source freshness"], description="dbt sub-command"),
        "full_refresh": Param(False, type="boolean", description="Rebuild incremental models from scratch"),
    },
)
def retail_dbt_maintenance():
    BashOperator(
        task_id="dbt",
        bash_command=DBT_COMMAND,
        env=DBT_ENV,
        append_env=True,
        pool=DUCKDB_POOL,
    )


retail_dbt_maintenance()
