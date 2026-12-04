"""DAG integrity tests: the cheapest, highest-value tests for any Airflow repo."""

from pathlib import Path

import pytest
from airflow.dag_processing.dagbag import DagBag

DAGS_DIR = Path(__file__).resolve().parents[1] / "dags"
EXPECTED = {"retail_daily", "retail_kpi_report", "retail_dbt_maintenance"}


@pytest.fixture(scope="module")
def dagbag() -> DagBag:
    return DagBag(dag_folder=str(DAGS_DIR))


def test_no_import_errors(dagbag: DagBag) -> None:
    assert dagbag.import_errors == {}


def test_expected_dags_present(dagbag: DagBag) -> None:
    assert EXPECTED <= set(dagbag.dag_ids)


def test_every_dag_has_tags_and_docs(dagbag: DagBag) -> None:
    for dag in dagbag.dags.values():
        assert dag.tags, dag.dag_id
        assert dag.doc_md, dag.dag_id


def test_retail_daily_shape(dagbag: DagBag) -> None:
    dag = dagbag.get_dag("retail_daily")
    assert dag.catchup and dag.max_active_runs == 1
    ids = set(dag.task_ids)
    assert {"extract", "landing_complete", "load", "check_raw", "check_gold"} <= ids
    assert any(t.startswith("dbt.mart_sales_analytics") for t in ids), "Cosmos should render one task per model"
    # dbt runs strictly between the raw checks and the gold check
    assert dag.get_task("check_raw").downstream_task_ids & {t for t in ids if t.startswith("dbt.")}


def test_duckdb_writers_use_the_pool(dagbag: DagBag) -> None:
    dag = dagbag.get_dag("retail_daily")
    # Ephemeral dbt models render as no-op EmptyOperators, so only real .run/.test tasks count.
    dbt_tasks = [t for t in dag.tasks if t.task_id.startswith("dbt.") and t.task_id.endswith((".run", ".test"))]
    writers = [t for t in dag.tasks if t.task_id in {"load", "check_raw", "check_gold"}] + dbt_tasks
    assert writers and all(t.pool == "duckdb" for t in writers)


def test_kpi_report_is_asset_scheduled(dagbag: DagBag) -> None:
    dag = dagbag.get_dag("retail_kpi_report")
    assert "retail_gold_marts" in str(dag.timetable.asset_condition)
