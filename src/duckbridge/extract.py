from __future__ import annotations

import os
import time
from datetime import datetime, timedelta
from uuid import UUID

import duckdb
import psycopg
from psycopg import sql

from .config import PG_TYPES, Dataset, Incremental, Source
from .storage import RunError


def extract(
    db: duckdb.DuckDBPyConnection, stage: str, dataset: Dataset, source: Source
) -> tuple[int, int | None]:
    rows, count, _, _ = extract_window(db, stage, dataset, source)
    return rows, count


def extract_window(
    db: duckdb.DuckDBPyConnection,
    stage: str,
    dataset: Dataset,
    source: Source,
    prior: datetime | None = None,
    expected_source: UUID | None = None,
) -> tuple[int, int | None, datetime | None, UUID | None]:
    spec = dataset.extract
    assert spec is not None
    dsn = os.environ.get(source.dsn_env)
    if not dsn:
        raise RunError("source_secret_missing")
    deadline = time.monotonic() + source.extraction_timeout_s

    relation = sql.Identifier(spec.schema_name, spec.table)
    projection = sql.SQL("SELECT {} FROM {}").format(
        sql.SQL(", ").join(sql.Identifier(column.source) for column in dataset.columns), relation
    )
    changes = spec.changes
    # Typed vectors preserve the existing target casts and avoid a DuckDB execute
    # per row. Only the current cursor batch is transposed.
    arrays = ", ".join(f"unnest(?::{column.type}[])" for column in dataset.columns)
    insert = f"INSERT INTO {stage} SELECT {arrays}"

    with psycopg.connect(
        dsn,
        connect_timeout=source.connect_timeout_s,
        tcp_user_timeout=source.statement_timeout_s * 1000,
        options=(
            f"-c statement_timeout={source.statement_timeout_s * 1000} "
            f"-c idle_in_transaction_session_timeout={source.idle_timeout_s * 1000} "
            "-c timezone=UTC"
        ),
    ) as conn:
        conn.read_only = True
        conn.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ

        def apply_budget() -> None:
            remaining_ms = int((deadline - time.monotonic()) * 1000)
            if remaining_ms <= 0:
                raise RunError("source_elapsed_timeout")
            conn.execute(
                "SELECT pg_catalog.set_config('statement_timeout', %s, true)",
                [str(min(remaining_ms, source.statement_timeout_s * 1000))],
            )

        source_id = None
        if changes is not None:
            apply_budget()
            try:
                identities = conn.execute(
                    "SELECT source_id FROM duckbridge_source.identity WHERE singleton IS TRUE LIMIT 2"
                ).fetchall()
            except (
                psycopg.errors.UndefinedTable,
                psycopg.errors.InvalidSchemaName,
                psycopg.errors.InsufficientPrivilege,
                psycopg.errors.UndefinedColumn,
            ):
                raise RunError("source_identity_unavailable") from None
            if len(identities) != 1 or not isinstance(identities[0][0], UUID):
                raise RunError("source_identity_invalid")
            source_id = identities[0][0]
            if expected_source is not None and source_id != expected_source:
                raise RunError("source_identity_mismatch")
        apply_budget()
        desc = conn.execute(projection + sql.SQL(" LIMIT 0")).description
        assert desc is not None
        for actual, expected in zip(desc, dataset.columns, strict=True):
            raw_type = expected.type.split("(")[0]
            if actual.type_code not in PG_TYPES[raw_type]:
                raise RunError("source_type_mismatch")
            if raw_type == "DECIMAL":
                precision, scale = map(int, expected.type[8:-1].split(","))
                if (
                    actual.precision is None
                    or actual.scale is None
                    or actual.scale < 0
                    or actual.scale > scale
                    or actual.precision - actual.scale > precision - scale
                ):
                    raise RunError("source_type_mismatch")
        predicate: sql.Composable = sql.SQL("")
        ordering: sql.Composable = sql.SQL("")
        parameters: tuple = ()
        checkpoint = None
        if changes is not None:
            tick = (
                changes.watermark if isinstance(changes, Incremental) else changes.partition_column
            )
            names = {col.target: col.source for col in dataset.columns}
            apply_budget()
            clock = conn.execute(
                """
                SELECT transaction_timestamp(), EXISTS (
                    SELECT 1 FROM pg_catalog.pg_attribute a
                    JOIN pg_catalog.pg_class c ON c.oid=a.attrelid
                    JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
                    WHERE n.nspname=%s AND c.relname=%s AND a.attname=%s
                      AND a.attnotnull AND NOT a.attisdropped
                )
                """,
                (spec.schema_name, spec.table, names[tick]),
            ).fetchone()
            assert clock is not None
            if not clock[1]:
                raise RunError("source_change_timestamp_requires_not_null")
            snapshot = clock[0]
            start = datetime.fromisoformat(changes.start_at)
            lower = max(start, prior - timedelta(days=changes.lookback_days)) if prior else start
            if isinstance(changes, Incremental):
                checkpoint = snapshot
                if changes.max_window_days is not None:
                    checkpoint = min(
                        snapshot, (prior or start) + timedelta(days=changes.max_window_days)
                    )
                upper = checkpoint
            else:
                checkpoint = snapshot - timedelta(days=changes.mutable_days)
                upper = snapshot
            if upper < start or (prior is not None and checkpoint < prior):
                raise RunError("source_change_clock_regressed")
            predicate = sql.SQL(" WHERE {} >= %s AND {} <= %s").format(
                sql.Identifier(names[tick]), sql.Identifier(names[tick])
            )
            ordering = sql.SQL(" ORDER BY {}").format(
                sql.SQL(", ").join(sql.Identifier(names[key]) for key in [tick, *changes.keys])
            )
            parameters = (lower, upper)
        source_count = None
        if spec.count_exact:
            apply_budget()
            count = conn.execute(
                sql.SQL("SELECT count(*) FROM {}").format(relation) + predicate,
                parameters,
            ).fetchone()
            assert count is not None
            source_count = count[0]

        streamed = 0
        with conn.cursor(name="duckbridge_extract") as cursor:
            apply_budget()
            cursor.execute(projection + predicate + ordering, parameters)
            while True:
                apply_budget()
                batch = cursor.fetchmany(source.batch_size)
                if not batch:
                    break
                db.execute(insert, [list(column) for column in zip(*batch, strict=True)])
                streamed += len(batch)
    if time.monotonic() >= deadline:
        raise RunError("source_elapsed_timeout")
    return streamed, source_count, checkpoint, source_id
