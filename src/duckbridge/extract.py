from __future__ import annotations

import os
import time

import duckdb
import psycopg
from psycopg import sql

from .config import PG_TYPES, Dataset, Source
from .storage import RunError


def extract(
    db: duckdb.DuckDBPyConnection, stage: str, dataset: Dataset, source: Source
) -> tuple[int, int | None]:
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
    placeholders = ", ".join("?" for _ in dataset.columns)
    insert = f"INSERT INTO {stage} VALUES ({placeholders})"

    with psycopg.connect(
        dsn,
        connect_timeout=source.connect_timeout_s,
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
        source_count = None
        if spec.exact_count:
            apply_budget()
            count = conn.execute(sql.SQL("SELECT count(*) FROM {}").format(relation)).fetchone()
            assert count is not None
            source_count = count[0]

        streamed = 0
        with conn.cursor(name="duckbridge_extract") as cursor:
            apply_budget()
            cursor.execute(projection)
            while True:
                apply_budget()
                batch = cursor.fetchmany(source.batch_size)
                if not batch:
                    break
                db.executemany(insert, batch)
                streamed += len(batch)
    if time.monotonic() >= deadline:
        raise RunError("source_elapsed_timeout")
    return streamed, source_count
