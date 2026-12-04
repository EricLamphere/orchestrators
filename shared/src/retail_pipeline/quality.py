"""Orchestrator-agnostic data quality checks.

dbt tests cover the modeled layers. These checks guard the raw layer and the
final output, and each orchestrator surfaces them in its own way (Dagster asset
checks, Prefect task results, Airflow task failures).
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date

import duckdb

from retail_pipeline import warehouse
from retail_pipeline.datasets import DATASETS, Dataset, LoadStrategy


class DataQualityError(RuntimeError):
    pass


@dataclass(frozen=True)
class CheckResult:
    name: str
    passed: bool
    detail: str


def check_partition_not_empty(con: duckdb.DuckDBPyConnection, dataset: Dataset, day: date) -> CheckResult:
    if dataset.strategy is LoadStrategy.PARTITION:
        rows = warehouse.row_count(con, dataset.table, batch_date=day)
    else:
        # Dimensions are upserted (no per-day partition), so only "table not empty" is checkable.
        rows = warehouse.row_count(con, dataset.table)
    return CheckResult(f"{dataset.table}_not_empty", rows > 0, f"{rows} rows")


def check_no_null_keys(con: duckdb.DuckDBPyConnection, dataset: Dataset) -> CheckResult:
    name = f"{dataset.table}_keys_not_null"
    if not warehouse.table_exists(con, dataset.table):
        return CheckResult(name, False, "table does not exist")
    predicate = " or ".join(f'"{c}" is null' for c in dataset.key_columns)
    nulls = con.execute(f"select count(*) from {warehouse.qualified(dataset.table)} where {predicate}").fetchone()[0]
    return CheckResult(name, nulls == 0, f"{nulls} rows with null keys")


def check_keys_unique(con: duckdb.DuckDBPyConnection, dataset: Dataset) -> CheckResult:
    name = f"{dataset.table}_keys_unique"
    if not warehouse.table_exists(con, dataset.table):
        return CheckResult(name, False, "table does not exist")
    keys = ", ".join(f'"{c}"' for c in dataset.key_columns)
    dupes = con.execute(
        f"select count(*) from (select {keys} from {warehouse.qualified(dataset.table)} group by {keys} having count(*) > 1)"
    ).fetchone()[0]
    return CheckResult(name, dupes == 0, f"{dupes} duplicate keys")


def raw_checks(con: duckdb.DuckDBPyConnection, dataset: Dataset, day: date) -> tuple[CheckResult, ...]:
    return (
        check_partition_not_empty(con, dataset, day),
        check_no_null_keys(con, dataset),
        check_keys_unique(con, dataset),
    )


def all_raw_checks(con: duckdb.DuckDBPyConnection, day: date) -> tuple[CheckResult, ...]:
    return tuple(result for dataset in DATASETS.values() for result in raw_checks(con, dataset, day))


def check_gold_freshness(con: duckdb.DuckDBPyConnection, day: date) -> CheckResult:
    """The sales mart should contain the business date we just processed."""
    name = "mart_sales_analytics_has_batch_date"
    if not warehouse.table_exists(con, "mart_sales_analytics", warehouse.GOLD_SCHEMA):
        return CheckResult(name, False, "mart_sales_analytics does not exist (has dbt run?)")
    rows = con.execute(
        f"select count(*) from {warehouse.qualified('mart_sales_analytics', warehouse.GOLD_SCHEMA)} where order_date = ?",
        [day],
    ).fetchone()[0]
    return CheckResult(name, rows > 0, f"{rows} mart rows for {day}")


def raise_on_failure(results: tuple[CheckResult, ...]) -> tuple[CheckResult, ...]:
    failures = [r for r in results if not r.passed]
    if failures:
        summary = "; ".join(f"{r.name}: {r.detail}" for r in failures)
        raise DataQualityError(f"{len(failures)} data quality check(s) failed: {summary}")
    return results
