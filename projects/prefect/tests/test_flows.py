from datetime import date
from pathlib import Path

import pytest
from retail_pipeline import pipeline, warehouse
from retail_pipeline.config import Settings

from retail_prefect.flows import daily_pipeline as daily_module
from retail_prefect.flows.backfill import InvalidDateRangeError, backfill, date_range
from retail_prefect.flows.daily_pipeline import daily_pipeline
from retail_prefect.flows.kpi_report import kpi_report
from retail_prefect.serve import build_deployments

DAY = date(2026, 11, 10)


@pytest.mark.integration
def test_daily_pipeline_then_report(data_dir: Path) -> None:
    results = daily_pipeline(batch_date=DAY)
    assert {r.dataset for r in results} == {"products", "customers", "sales", "ga_sessions", "inventory_snapshots"}
    with warehouse.connect(Settings.from_env().duckdb_path, read_only=True) as con:
        assert warehouse.row_count(con, "mart_sales_analytics", warehouse.GOLD_SCHEMA) > 0

    path = Path(kpi_report())  # no date -> latest date in the mart
    assert path.name == f"kpi_{DAY}.md" and path.exists()


@pytest.mark.integration
def test_backfill_runs_each_day_as_subflow() -> None:
    assert backfill(start_date=date(2026, 11, 1), end_date=date(2026, 11, 2), run_dbt_build=False) == 2
    with warehouse.connect(Settings.from_env().duckdb_path, read_only=True) as con:
        assert warehouse.row_count(con, "raw_sales", batch_date=date(2026, 11, 2)) > 0


def test_date_range_validation() -> None:
    assert date_range(date(2026, 1, 1), date(2026, 1, 3))[-1] == date(2026, 1, 3)
    with pytest.raises(InvalidDateRangeError):
        date_range(date(2026, 1, 2), date(2026, 1, 1))


def test_extract_retries_transient_failures(monkeypatch: pytest.MonkeyPatch) -> None:
    real_extract = pipeline.extract
    calls = {"n": 0}

    def flaky(*args, **kwargs):
        calls["n"] += 1
        if calls["n"] == 1:
            raise pipeline.SourceUnavailableError("simulated")
        return real_extract(*args, **kwargs)

    monkeypatch.setattr(daily_module.pipeline, "extract", flaky)
    fast = daily_module.extract_dataset.with_options(retry_delay_seconds=0)
    result = fast("products", DAY)
    assert result.rows > 0 and calls["n"] == 2


def test_failed_flow_writes_alert(monkeypatch: pytest.MonkeyPatch, data_dir: Path) -> None:
    def always_down(*args, **kwargs):
        raise pipeline.SourceUnavailableError("down")

    monkeypatch.setattr(daily_module.pipeline, "extract", always_down)
    monkeypatch.setattr(daily_module, "extract_dataset", daily_module.extract_dataset.with_options(retries=0))
    state = daily_pipeline(batch_date=DAY, run_dbt_build=False, return_state=True)
    assert state.is_failed()
    assert "retail-daily-pipeline" in (data_dir / "alerts.log").read_text()


def test_deployments_are_defined() -> None:
    deployments = {d.name: d for d in build_deployments()}
    assert set(deployments) == {"daily", "manual", "on-gold-updated"}
    assert deployments["on-gold-updated"].triggers
