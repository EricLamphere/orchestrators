from __future__ import annotations

import random
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta
from pathlib import Path

import duckdb
import pytest

from retail_pipeline import pipeline, quality, warehouse
from retail_pipeline.config import Settings
from retail_pipeline.datasets import DATASET_NAMES, get_dataset


def _load_all(settings: Settings, day: date) -> None:
    for name in DATASET_NAMES:
        pipeline.extract_and_load(name, day, settings)


def test_partition_load_is_idempotent(settings: Settings, day: date) -> None:
    first = pipeline.extract_and_load("sales", day, settings)
    second = pipeline.extract_and_load("sales", day, settings)
    assert first.rows == second.rows
    with warehouse.connect(settings.duckdb_path, read_only=True) as con:
        assert warehouse.row_count(con, "raw_sales") == first.rows
        assert warehouse.row_count(con, "raw_sales", batch_date=day) == first.rows


def test_partitions_accumulate_across_days(settings: Settings, day: date) -> None:
    a = pipeline.extract_and_load("sales", day, settings)
    b = pipeline.extract_and_load("sales", day + timedelta(days=1), settings)
    with warehouse.connect(settings.duckdb_path, read_only=True) as con:
        assert warehouse.row_count(con, "raw_sales") == a.rows + b.rows


def test_upsert_never_shrinks_dimension(settings: Settings) -> None:
    later = pipeline.extract_and_load("customers", date(2026, 11, 20), settings)
    pipeline.extract_and_load("customers", date(2026, 11, 1), settings)  # older snapshot (backfill)
    with warehouse.connect(settings.duckdb_path, read_only=True) as con:
        assert warehouse.row_count(con, "raw_customers") == later.rows
        assert quality.check_keys_unique(con, get_dataset("customers")).passed


def test_load_without_extract_raises(settings: Settings, day: date) -> None:
    with pytest.raises(pipeline.MissingLandingDataError):
        pipeline.load("sales", day, settings)


def test_load_batch_missing_file(settings: Settings, day: date, tmp_path: Path) -> None:
    with warehouse.connect(settings.duckdb_path) as con, pytest.raises(FileNotFoundError):
        warehouse.load_batch(con, get_dataset("sales"), day, tmp_path / "nope.parquet")


def test_simulated_source_failure(tmp_path: Path, day: date) -> None:
    flaky = Settings.from_env({"RETAIL_DATA_DIR": str(tmp_path), "RETAIL_FAILURE_RATE": "1"})
    with pytest.raises(pipeline.SourceUnavailableError):
        pipeline.extract("sales", day, flaky, rng=random.Random(0))


def test_raw_checks_pass_after_full_load(settings: Settings, day: date) -> None:
    _load_all(settings, day)
    with warehouse.connect(settings.duckdb_path, read_only=True) as con:
        results = quality.all_raw_checks(con, day)
    assert results and all(r.passed for r in results)
    assert quality.raise_on_failure(results) == results


def test_checks_fail_on_missing_tables(settings: Settings, day: date) -> None:
    with warehouse.connect(settings.duckdb_path) as con:
        results = quality.raw_checks(con, get_dataset("sales"), day)
        fresh = quality.check_gold_freshness(con, day)
    assert not any(r.passed for r in results)
    assert not fresh.passed
    with pytest.raises(quality.DataQualityError, match="failed"):
        quality.raise_on_failure(results)


def test_connect_retries_then_raises_on_lock(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    calls = {"n": 0}

    def locked(*args: object, **kwargs: object) -> None:
        calls["n"] += 1
        raise duckdb.IOException("Could not set lock on file")

    monkeypatch.setattr(warehouse.duckdb, "connect", locked)
    monkeypatch.setattr(warehouse.time, "sleep", lambda s: None)
    with pytest.raises(warehouse.WarehouseLockedError):
        with warehouse.connect(tmp_path / "w.duckdb", attempts=3):
            pass
    assert calls["n"] == 3


def test_connect_reraises_non_lock_errors(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    def broken(*args: object, **kwargs: object) -> None:
        raise duckdb.IOException("disk on fire")

    monkeypatch.setattr(warehouse.duckdb, "connect", broken)
    with pytest.raises(duckdb.IOException, match="disk on fire"):
        with warehouse.connect(tmp_path / "w.duckdb"):
            pass


class _FailingInsertConnection:
    """Delegates to a real connection but blows up on the INSERT step."""

    def __init__(self, con: duckdb.DuckDBPyConnection) -> None:
        self._con = con

    def execute(self, sql: str, params: object = None) -> duckdb.DuckDBPyConnection:
        if sql.startswith("insert into"):
            raise duckdb.ConversionException("boom")
        return self._con.execute(sql, params) if params is not None else self._con.execute(sql)


def test_load_rolls_back_on_error(settings: Settings, day: date) -> None:
    first = pipeline.extract_and_load("sales", day, settings)
    path = pipeline.extract("sales", day, settings).path
    with warehouse.connect(settings.duckdb_path) as con:
        with pytest.raises(duckdb.ConversionException):
            warehouse.load_batch(_FailingInsertConnection(con), get_dataset("sales"), day, path)  # type: ignore[arg-type]
        # The DELETE that ran before the failure must have been rolled back.
        assert warehouse.row_count(con, "raw_sales") == first.rows


def test_raise_on_failure_passes_through_clean_results() -> None:
    ok = (quality.CheckResult("a", True, "fine"),)
    assert quality.raise_on_failure(ok) == ok


def test_read_only_falls_back_when_process_holds_read_write(settings: Settings, day: date) -> None:
    pipeline.extract_and_load("products", day, settings)
    with warehouse.connect(settings.duckdb_path) as rw:
        with warehouse.connect(settings.duckdb_path, read_only=True) as ro:
            assert warehouse.row_count(ro, "raw_products") == warehouse.row_count(rw, "raw_products")


def test_other_connection_errors_propagate(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    def broken(*args: object, **kwargs: object) -> None:
        raise duckdb.ConnectionException("something else")

    monkeypatch.setattr(warehouse.duckdb, "connect", broken)
    with pytest.raises(duckdb.ConnectionException):
        with warehouse.connect(tmp_path / "w.duckdb", read_only=True):
            pass


def test_concurrent_loads_in_one_process_do_not_conflict(settings: Settings, day: date) -> None:
    """Regression: mapped Prefect tasks run as threads and used to race on CREATE SCHEMA."""
    for name in DATASET_NAMES:
        pipeline.extract(name, day, settings)
    with ThreadPoolExecutor(max_workers=len(DATASET_NAMES)) as pool:
        results = list(pool.map(lambda n: pipeline.load(n, day, settings), DATASET_NAMES))
    assert all(r.rows > 0 for r in results)
