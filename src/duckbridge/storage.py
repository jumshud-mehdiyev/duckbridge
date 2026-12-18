from __future__ import annotations

import fcntl
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import duckdb

from .config import Plan, quote

CATALOG_VERSION = 5


class BusyError(Exception):
    def __init__(self, category: str, retries: int, elapsed_ms: int):
        self.category = category
        self.retries = retries
        self.elapsed_ms = elapsed_ms


class RunError(Exception):
    """Carries a framework-owned diagnostic code and optional validated identifiers."""


@contextmanager
def workspace_lock(path: Path) -> Iterator[None]:
    path.parent.mkdir(parents=True, exist_ok=True)
    lock_path = path.with_name(f"{path.name}.lock")
    with lock_path.open("ab") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise BusyError("workspace_writer", 0, 0) from None
        yield


@contextmanager
def writer(plan: Plan, *, native_import: bool = False) -> Iterator[duckdb.DuckDBPyConnection]:
    with workspace_lock(plan.path):
        with open_writer(plan, native_import=native_import) as db:
            yield db


@contextmanager
def open_writer(plan: Plan, *, native_import: bool = False) -> Iterator[duckdb.DuckDBPyConnection]:
    """Open the database while the caller holds workspace_lock."""
    config: dict[str, str | bool | int | float | list[str]] = {
        "threads": str(plan.workspace.threads),
        "memory_limit": f"{plan.workspace.memory_mb}MiB",
        "max_temp_directory_size": f"{plan.workspace.spill_mb}MiB",
        "enable_external_access": "true" if native_import else "false",
        "autoinstall_known_extensions": "false",
        "autoload_known_extensions": "false",
    }
    spill = str(plan.path) + ".tmp"
    config["temp_directory"] = spill
    started = time.monotonic()
    deadline = started + plan.workspace.busy_timeout_ms / 1000
    retries = 0
    while True:
        try:
            db = duckdb.connect(str(plan.path), config=config)
            break
        except duckdb.IOException as exc:
            if "could not set lock on file" not in str(exc).lower():
                raise
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise BusyError(
                    "native_file", retries, round((time.monotonic() - started) * 1000)
                ) from None
            time.sleep(min(0.025 * 2 ** min(retries, 4), remaining))
            retries += 1
    with db:
        db.execute("SET TimeZone = 'UTC'")
        if not native_import:
            seal(db)
        yield db


def seal(db: duckdb.DuckDBPyConnection) -> None:
    db.execute("SET enable_external_access = false")
    db.execute("SET lock_configuration = true")


def current_catalog(db: duckdb.DuckDBPyConnection) -> str:
    result = db.execute("SELECT current_database()").fetchone()
    assert result is not None
    return quote(result[0])


def initialize(db: duckdb.DuckDBPyConnection) -> None:
    catalog = current_catalog(db)
    db.begin()
    try:
        db.execute(f"CREATE SCHEMA IF NOT EXISTS {catalog}.ops")
        db.execute(
            f"CREATE TABLE IF NOT EXISTS {catalog}.ops.catalog (version INTEGER PRIMARY KEY)"
        )
        versions = db.execute(f"SELECT version FROM {catalog}.ops.catalog").fetchall()
        if not versions:
            db.execute(f"INSERT INTO {catalog}.ops.catalog VALUES (?)", [CATALOG_VERSION])
        elif versions in ([(1,)], [(2,)], [(3,)], [(4,)]):
            db.execute(f"UPDATE {catalog}.ops.catalog SET version = ?", [CATALOG_VERSION])
        elif versions != [(CATALOG_VERSION,)]:
            raise RunError("unsupported_catalog_version")
        for name in ("raw", "silver", "gold"):
            db.execute(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{name}")
        db.execute(f"""
            CREATE TABLE IF NOT EXISTS {catalog}.ops.runs (
                run_id VARCHAR PRIMARY KEY, status VARCHAR NOT NULL,
                started_at TIMESTAMPTZ NOT NULL, finished_at TIMESTAMPTZ,
                duration_ms BIGINT, diagnostic VARCHAR, dataset_id VARCHAR,
                config_digest VARCHAR NOT NULL, sql_digest VARCHAR NOT NULL,
                duckdb_version VARCHAR NOT NULL, psycopg_version VARCHAR NOT NULL
            );
            CREATE TABLE IF NOT EXISTS {catalog}.ops.datasets (
                run_id VARCHAR, dataset_id VARCHAR, layer VARCHAR, target_table VARCHAR,
                row_count BIGINT, streamed_count BIGINT, source_count BIGINT,
                duration_ms BIGINT, PRIMARY KEY (run_id, dataset_id)
            );
            CREATE TABLE IF NOT EXISTS {catalog}.ops.rules (
                run_id VARCHAR, dataset_id VARCHAR, rule_id VARCHAR,
                passed BOOLEAN, blocking BOOLEAN, observed BIGINT,
                PRIMARY KEY (run_id, dataset_id, rule_id)
            );
            CREATE TABLE IF NOT EXISTS {catalog}.ops.workspace_identity (
                singleton BOOLEAN PRIMARY KEY CHECK (singleton), workspace_id UUID NOT NULL
            );
            INSERT INTO {catalog}.ops.workspace_identity
                SELECT true, uuid() WHERE NOT EXISTS (SELECT 1 FROM {catalog}.ops.workspace_identity);
            CREATE TABLE IF NOT EXISTS {catalog}.ops.publication_receipts (
                run_id VARCHAR PRIMARY KEY, config_digest VARCHAR NOT NULL,
                sql_digest VARCHAR NOT NULL, recorded_at TIMESTAMPTZ NOT NULL
            );
            CREATE TABLE IF NOT EXISTS {catalog}.ops.checkpoints (
                layer VARCHAR, target_table VARCHAR, watermark TIMESTAMPTZ NOT NULL,
                fingerprint VARCHAR NOT NULL, run_id VARCHAR NOT NULL,
                PRIMARY KEY (layer, target_table)
            );
            ALTER TABLE {catalog}.ops.checkpoints ADD COLUMN IF NOT EXISTS source_id UUID;
            CREATE TABLE IF NOT EXISTS {catalog}.ops.date_batches (
                run_id VARCHAR, dataset_id VARCHAR, ordinal INTEGER,
                lower_date DATE, upper_date DATE, inserted_rows BIGINT, duration_ms BIGINT,
                memory_bytes BIGINT, temporary_bytes BIGINT,
                PRIMARY KEY (run_id, dataset_id, ordinal)
            );
            CREATE TABLE IF NOT EXISTS {catalog}.ops.serving_contracts (
                table_name VARCHAR PRIMARY KEY, columns_json VARCHAR NOT NULL
            );
            CREATE TABLE IF NOT EXISTS {catalog}.ops.publications (
                layer VARCHAR, target_table VARCHAR, dataset_id VARCHAR, run_id VARCHAR,
                PRIMARY KEY (layer, target_table)
            )
            """)
        db.execute(f"""
            UPDATE {catalog}.ops.runs SET status = 'abandoned', finished_at = current_timestamp,
                diagnostic = 'interrupted_run'
            WHERE status = 'running'
            """)
        db.commit()
    except BaseException:
        db.rollback()
        raise


def records(cursor: duckdb.DuckDBPyConnection) -> list[dict]:
    names = [column[0] for column in cursor.description]
    return [dict(zip(names, row, strict=True)) for row in cursor.fetchall()]


def history(plan: Plan, limit: int, *, successful_only: bool = False) -> list[dict]:
    with duckdb.connect(
        str(plan.path), read_only=True, config={"threads": "1", "enable_external_access": "false"}
    ) as db:
        db.execute("SET TimeZone = 'UTC'")
        catalog = current_catalog(db)
        rows = records(
            db.execute(
                f"""
            SELECT * FROM {catalog}.ops.runs
                WHERE NOT ? OR status='succeeded'
                ORDER BY started_at DESC, run_id DESC LIMIT ?
            """,
                [successful_only, limit],
            )
        )
        version = db.execute(f"SELECT version FROM {catalog}.ops.catalog").fetchone()
        for row in rows:
            row["datasets"] = records(
                db.execute(
                    f"""
                SELECT dataset_id, layer, target_table, row_count, streamed_count, source_count,
                       duration_ms FROM {catalog}.ops.datasets WHERE run_id = ? ORDER BY dataset_id
                """,
                    [row["run_id"]],
                )
            )
            row["rules"] = records(
                db.execute(
                    f"""
                SELECT dataset_id, rule_id, passed, blocking, observed
                FROM {catalog}.ops.rules WHERE run_id = ? ORDER BY dataset_id, rule_id
                """,
                    [row["run_id"]],
                )
            )
            if version and version[0] >= 3:
                row["date_batches"] = records(
                    db.execute(
                        f"""
                    SELECT dataset_id, ordinal, lower_date, upper_date, inserted_rows, duration_ms,
                           memory_bytes, temporary_bytes
                    FROM {catalog}.ops.date_batches WHERE run_id=? ORDER BY dataset_id, ordinal
                    """,
                        [row["run_id"]],
                    )
                )
        return rows
