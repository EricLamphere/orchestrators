"""Loading landed Parquet files into DuckDB raw tables.

Raw tables live in the `main_raw` schema, which is exactly where the original
duckdb_dbt project's seeds landed, so the dbt sources need no changes.

Two audit columns are added to every raw table:
    _batch_date  the business date the row belongs to
    _loaded_at   when the load ran (drives dbt incremental models)
"""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import date
from pathlib import Path

import duckdb

from retail_pipeline.datasets import Dataset, LoadStrategy

RAW_SCHEMA = "main_raw"
GOLD_SCHEMA = "main_gold"

logger = logging.getLogger(__name__)

# DuckDB's file lock stops *other processes* from writing, but threads inside one
# process (Prefect mapped tasks, for example) can still race on DDL such as
# CREATE SCHEMA and hit "write-write conflict". One lock per database file
# serializes writers within the process too.
_WRITE_LOCKS: dict[str, threading.RLock] = {}
_WRITE_LOCKS_GUARD = threading.Lock()


def _write_lock(path: Path) -> threading.RLock:
    key = str(path.resolve())
    with _WRITE_LOCKS_GUARD:
        return _WRITE_LOCKS.setdefault(key, threading.RLock())  # re-entrant: nested writes in one thread are fine


class WarehouseLockedError(RuntimeError):
    """DuckDB allows one writer process at a time; raised when we never got the lock."""


@contextmanager
def connect(
    path: Path,
    *,
    read_only: bool = False,
    attempts: int = 6,
    backoff_seconds: float = 1.0,
) -> Iterator[duckdb.DuckDBPyConnection]:
    """Open DuckDB, retrying while another process holds the file lock."""
    path.parent.mkdir(parents=True, exist_ok=True)
    writer_lock = None if read_only else _write_lock(path)
    if writer_lock is not None:
        writer_lock.acquire()
    try:
        with _open(path, read_only=read_only, attempts=attempts, backoff_seconds=backoff_seconds) as con:
            yield con
    finally:
        if writer_lock is not None:
            writer_lock.release()


@contextmanager
def _open(
    path: Path, *, read_only: bool, attempts: int, backoff_seconds: float
) -> Iterator[duckdb.DuckDBPyConnection]:
    con = None
    for attempt in range(1, attempts + 1):
        try:
            con = duckdb.connect(str(path), read_only=read_only)
            break
        except duckdb.ConnectionException as exc:
            # DuckDB refuses a read-only connection if *this process* already has the
            # file open read-write (dbt-duckdb keeps one open after an in-process run).
            # Within one process sharing the read-write instance is safe, so fall back.
            if not read_only or "different configuration" not in str(exc):
                raise
            logger.debug("Reusing this process's read-write DuckDB instance for %s", path)
            con = duckdb.connect(str(path))
            break
        except duckdb.IOException as exc:
            if "lock" not in str(exc).lower():
                raise  # permissions, missing file, ...: not a lock problem, keep the real error
            if attempt == attempts:
                raise WarehouseLockedError(f"Could not open {path}: {exc}") from exc
            wait = backoff_seconds * 2 ** (attempt - 1)
            logger.warning("DuckDB file %s is locked (attempt %d/%d); retrying in %.1fs", path, attempt, attempts, wait)
            time.sleep(wait)
    assert con is not None
    try:
        yield con
    finally:
        con.close()


def qualified(table: str, schema: str = RAW_SCHEMA) -> str:
    return f'"{schema}"."{table}"'


def table_exists(con: duckdb.DuckDBPyConnection, table: str, schema: str = RAW_SCHEMA) -> bool:
    row = con.execute(
        "select count(*) from information_schema.tables where table_schema = ? and table_name = ?",
        [schema, table],
    ).fetchone()
    return bool(row and row[0])


def _ensure_table(con: duckdb.DuckDBPyConnection, dataset: Dataset, parquet_path: Path) -> None:
    con.execute(f'create schema if not exists "{RAW_SCHEMA}"')
    con.execute(
        f"create table if not exists {qualified(dataset.table)} as "
        "select *, cast(null as date) as _batch_date, cast(null as timestamp) as _loaded_at "
        "from read_parquet(?) limit 0",
        [str(parquet_path)],
    )


def load_batch(con: duckdb.DuckDBPyConnection, dataset: Dataset, day: date, parquet_path: Path) -> int:
    """Idempotently merge one landed batch into its raw table. Returns rows inserted."""
    if not parquet_path.exists():
        raise FileNotFoundError(f"No landed file for {dataset.name} on {day}: {parquet_path}")
    _ensure_table(con, dataset, parquet_path)
    table = qualified(dataset.table)
    con.execute("begin transaction")
    try:
        con.execute("create or replace temp table _batch as select * from read_parquet(?)", [str(parquet_path)])
        if dataset.strategy is LoadStrategy.PARTITION:
            con.execute(f"delete from {table} where _batch_date = ?", [day])
        else:
            join = " and ".join(f'{table}."{c}" = _batch."{c}"' for c in dataset.key_columns)
            con.execute(f"delete from {table} using _batch where {join}")
        con.execute(
            f"insert into {table} by name "
            "select *, cast(? as date) as _batch_date, cast(current_timestamp as timestamp) as _loaded_at from _batch",
            [day],
        )
        inserted = con.execute("select count(*) from _batch").fetchone()[0]
        con.execute("commit")
    except Exception:
        con.execute("rollback")
        raise
    logger.info("Loaded %d rows into %s for %s", inserted, dataset.table, day)
    return int(inserted)


def row_count(con: duckdb.DuckDBPyConnection, table: str, schema: str = RAW_SCHEMA, batch_date: date | None = None) -> int:
    if not table_exists(con, table, schema):
        return 0
    sql = f"select count(*) from {qualified(table, schema)}"
    params: list[object] = []
    if batch_date is not None:
        sql += " where _batch_date = ?"
        params.append(batch_date)
    return int(con.execute(sql, params).fetchone()[0])
