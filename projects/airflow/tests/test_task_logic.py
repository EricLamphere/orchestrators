"""Call the TaskFlow functions directly: no scheduler needed."""

from dataclasses import dataclass, field
from datetime import date

import pytest
from airflow.dag_processing.dagbag import DagBag
from retail.config import GOLD_MARTS_ASSET, SETTINGS
from retail_kpi_report import MissingBatchDateError, batch_dates_from_events
from retail_pipeline import pipeline, warehouse
from retail_pipeline.datasets import DATASET_NAMES

from tests.test_dag_integrity import DAGS_DIR

DS = "2026-11-10"


@dataclass
class FakeEvent:
    extra: dict = field(default_factory=dict)


@pytest.fixture(scope="module")
def daily():
    return DagBag(dag_folder=str(DAGS_DIR)).get_dag("retail_daily")


def test_batch_dates_from_events() -> None:
    events = [FakeEvent({"batch_date": "2026-11-02"}), FakeEvent({"batch_date": "2026-11-01"}), FakeEvent({})]
    assert batch_dates_from_events(events) == [date(2026, 11, 1), date(2026, 11, 2)]
    with pytest.raises(MissingBatchDateError):
        batch_dates_from_events([FakeEvent()])


@pytest.mark.integration
def test_extract_sensor_load_and_checks(daily) -> None:
    sensor = daily.get_task("landing_complete").python_callable
    assert sensor(ds=DS).is_done is False

    for name in DATASET_NAMES:
        daily.get_task("extract").python_callable(dataset=name, ds=DS)
    assert sensor(ds=DS).is_done is True

    rows = [daily.get_task("load").python_callable(dataset=name, ds=DS) for name in DATASET_NAMES]
    assert all(r > 0 for r in rows)
    assert daily.get_task("check_raw").python_callable(ds=DS)

    with warehouse.connect(SETTINGS.duckdb_path, read_only=True) as con:
        assert warehouse.row_count(con, "raw_sales", batch_date=date.fromisoformat(DS)) > 0


@pytest.mark.integration
def test_check_gold_fails_before_dbt(daily) -> None:
    pipeline.extract_and_load("sales", date.fromisoformat(DS), SETTINGS)
    with pytest.raises(Exception, match="mart_sales_analytics"):
        daily.get_task("check_gold").python_callable(ds=DS, outlet_events={GOLD_MARTS_ASSET: FakeEvent()})
