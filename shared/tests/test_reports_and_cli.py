from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest

from retail_pipeline import cli, reports, warehouse
from retail_pipeline.config import Settings

GOLD = warehouse.GOLD_SCHEMA


def _fake_gold(settings: Settings, day: date) -> None:
    with warehouse.connect(settings.duckdb_path) as con:
        con.execute(f"create schema {GOLD}")
        con.execute(
            f"create table {GOLD}.mart_sales_analytics as select ?::date as order_date, 3 as orders, "
            "100.0 as net_revenue, 40.0 as gross_margin_dollars",
            [day],
        )
        con.execute(
            f"create table {GOLD}.mart_web_analytics as select ?::date as session_date, 50 as sessions, 5 as conversions",
            [day],
        )
        con.execute(
            f"create table {GOLD}.mart_inventory as select ?::date as snapshot_date, true as is_below_reorder",
            [day],
        )


def test_build_and_write_report(settings: Settings, day: date) -> None:
    _fake_gold(settings, day)
    with warehouse.connect(settings.duckdb_path, read_only=True) as con:
        report = reports.build_kpi_report(con, day)
    assert report.orders == 3 and report.net_revenue == 100.0
    assert report.gross_margin_pct == 0.4 and report.conversion_rate == 0.1
    assert report.low_stock_items == 1
    path = reports.write_report(settings.reports_dir, report, "pytest")
    assert "40.0%" in path.read_text() and "pytest" in path.read_text()


def test_report_refuses_days_without_data(settings: Settings, day: date) -> None:
    _fake_gold(settings, day)
    with warehouse.connect(settings.duckdb_path, read_only=True) as con, pytest.raises(reports.ReportDataMissingError):
        reports.build_kpi_report(con, date(2020, 1, 1))


def test_render_handles_missing_ratios() -> None:
    report = reports.KpiReport(date(2026, 1, 1), 0, 0.0, None, 0, None, 0)
    assert "n/a" in reports.render_markdown(report, "x")


def test_report_requires_marts(settings: Settings, day: date) -> None:
    with warehouse.connect(settings.duckdb_path) as con, pytest.raises(reports.ReportDataMissingError):
        reports.build_kpi_report(con, day)


@pytest.fixture
def cli_env(settings: Settings, monkeypatch: pytest.MonkeyPatch) -> Settings:
    monkeypatch.setenv("RETAIL_DATA_DIR", str(settings.data_dir))
    return settings


def test_cli_extract_load_report(cli_env: Settings, day: date, capsys: pytest.CaptureFixture[str]) -> None:
    assert cli.main(["extract", "--date", day.isoformat()]) == 0
    assert cli.main(["load", "--date", day.isoformat(), "--dataset", "sales"]) == 0
    assert cli.main(["report", "--date", day.isoformat()]) == 1  # no gold marts yet
    _fake_gold(cli_env, day)
    assert cli.main(["report", "--date", day.isoformat()]) == 0
    assert "Daily KPI report" in capsys.readouterr().out


def test_cli_bad_config(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("RETAIL_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("RETAIL_FAILURE_RATE", "9")
    assert cli.main(["extract"]) == 2
