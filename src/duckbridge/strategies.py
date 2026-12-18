"""Transactional change application and constrained date-batch transforms."""

from __future__ import annotations

import hashlib
import json
import time
from collections.abc import Callable
from datetime import date, datetime, timedelta
from uuid import UUID

import duckdb

from .config import BATCH_FILTER, Dataset, Incremental, Plan, StaticMutable, quote
from .extract import extract_window
from .storage import RunError


def target_name(catalog: str, dataset: Dataset) -> str:
    return f"{catalog}.{quote(dataset.layer)}.{quote(dataset.table)}"


def exists(db: duckdb.DuckDBPyConnection, query: str, parameters: list | None = None) -> bool:
    return db.execute(query, parameters).fetchone() is not None


def match_keys(keys: list[str]) -> str:
    return " AND ".join(f"existing.{quote(key)} = incoming.{quote(key)}" for key in keys)


def differs(dataset: Dataset) -> str:
    return " OR ".join(
        f"existing.{quote(c.target)} IS DISTINCT FROM incoming.{quote(c.target)}"
        for c in dataset.columns
    )


def merge_incremental(
    db: duckdb.DuckDBPyConnection,
    dataset: Dataset,
    spec: Incremental,
    target: str,
    delta: str,
) -> None:
    join = match_keys(spec.keys)
    tick = quote(spec.watermark)
    update = ""
    if spec.mode == "append":
        if exists(
            db,
            f"""
            SELECT 1 FROM {target} AS existing JOIN {delta} AS incoming ON {join}
            WHERE {differs(dataset)} LIMIT 1
            """,
        ):
            raise RunError("append_key_conflict")
    else:
        assignments = ", ".join(
            f"{quote(c.target)} = incoming.{quote(c.target)}" for c in dataset.columns
        )
        update = f"""
            WHEN MATCHED AND incoming.{tick} >= existing.{tick} AND ({differs(dataset)})
            THEN UPDATE SET {assignments}
            """
    db.execute(f"""
        MERGE INTO {target} AS existing USING {delta} AS incoming ON {join}
        {update}
        WHEN NOT MATCHED THEN INSERT BY NAME
        """)


def merge_static(
    db: duckdb.DuckDBPyConnection,
    dataset: Dataset,
    spec: StaticMutable,
    target: str,
    delta: str,
    prior: datetime | None,
    boundary: datetime,
) -> None:
    partition = quote(spec.partition_column)
    join = match_keys(spec.keys)
    if spec.empty_mutable == "error" and not exists(
        db,
        f"""
        SELECT 1 FROM {delta} WHERE {partition} >= ? LIMIT 1
        """,
        [boundary],
    ):
        raise RunError("empty_mutable_slice")
    if prior is not None:
        if exists(
            db,
            f"""
            SELECT 1 FROM {target} AS existing JOIN {delta} AS incoming ON {join}
            WHERE existing.{partition} <> incoming.{partition}
                OR (existing.{partition} < ? AND ({differs(dataset)}))
            LIMIT 1
            """,
            [prior],
        ):
            raise RunError("static_history_or_partition_changed")
        if exists(
            db,
            f"""
            SELECT 1 FROM {target} AS existing WHERE
                existing.{partition} >= ? AND existing.{partition} < ?
                AND NOT EXISTS (SELECT 1 FROM {delta} AS incoming WHERE {join})
            LIMIT 1
            """,
            [prior, boundary],
        ):
            raise RunError("mutable_promotion_missing")
        # The mutable slice is authoritative. Promoting records are reinserted
        # from the consistent candidate, with the same key and partition.
        db.execute(f"DELETE FROM {target} WHERE {partition} >= ?", [prior])
    db.execute(f"""
        INSERT INTO {target} BY NAME
        SELECT incoming.* FROM {delta} AS incoming
        WHERE NOT EXISTS (SELECT 1 FROM {target} AS existing WHERE {join})
        """)


def apply_changes(
    db: duckdb.DuckDBPyConnection,
    catalog: str,
    plan: Plan,
    dataset: Dataset,
    delta: str,
    run_id: str,
) -> tuple[str, int, int | None]:
    extraction = dataset.extract
    assert extraction is not None and extraction.changes is not None
    spec = extraction.changes
    source = plan.sources[extraction.connection]
    fingerprint = hashlib.sha256(
        json.dumps(
            [
                dataset.id,
                extraction.model_dump(
                    exclude={
                        "count_mode": True,
                        "exact_count": True,
                        "incremental": {"lookback_days", "max_window_days"},
                        "static_mutable": {"lookback_days", "empty_mutable"},
                    }
                ),
                [c.model_dump() for c in dataset.columns],
                source.dsn_env,
            ],
            sort_keys=True,
        ).encode()
    ).hexdigest()
    saved = db.execute(
        f"""
        SELECT watermark, fingerprint, source_id FROM {catalog}.ops.checkpoints
        WHERE layer=? AND target_table=?
        """,
        [dataset.layer, dataset.table],
    ).fetchone()
    target = target_name(catalog, dataset)
    present = exists(
        db,
        """
        SELECT 1 FROM information_schema.tables
        WHERE table_catalog=current_database() AND table_schema=? AND table_name=?
        """,
        [dataset.layer, dataset.table],
    )
    if present != (saved is not None) or (saved is not None and fingerprint != saved[1]):
        raise RunError("change_checkpoint_contract_mismatch")
    prior = saved[0] if saved is not None else None
    expected_source = saved[2] if saved is not None else None
    if saved is not None and expected_source is None:
        raise RunError("legacy_checkpoint_requires_rebuild")
    if source.expected_identity is not None:
        approved = UUID(source.expected_identity)
        if expected_source is not None and expected_source != approved:
            raise RunError("source_identity_mismatch")
        expected_source = approved
    streamed, exact, cutoff, source_id = extract_window(
        db, delta, dataset, source, prior, expected_source
    )
    assert cutoff is not None and source_id is not None
    if db.execute(f"SELECT count(*) FROM {delta}").fetchone() != (streamed,) or (
        exact is not None and exact != streamed
    ):
        raise RunError("row_count_reconciliation_failed")
    keys = ", ".join(map(quote, spec.keys))
    absent = " OR ".join(f"{quote(key)} IS NULL" for key in spec.keys)
    if exists(db, f"SELECT 1 FROM {delta} WHERE {absent} LIMIT 1"):
        raise RunError("null_change_key")
    if exists(db, f"SELECT 1 FROM {delta} GROUP BY {keys} HAVING count(*) > 1 LIMIT 1"):
        raise RunError("duplicate_change_key")
    if not present:
        fields = ", ".join(
            f"{quote(c.target)} {c.type}" + ("" if c.nullable else " NOT NULL")
            for c in dataset.columns
        )
        db.execute(f"CREATE TABLE {target} ({fields})")
    if isinstance(spec, Incremental):
        merge_incremental(db, dataset, spec, target, delta)
    else:
        merge_static(db, dataset, spec, target, delta, prior, cutoff)
    db.execute(
        f"""
        INSERT OR REPLACE INTO {catalog}.ops.checkpoints
            (layer,target_table,watermark,fingerprint,run_id,source_id) VALUES (?, ?, ?, ?, ?, ?)
        """,
        [dataset.layer, dataset.table, cutoff, fingerprint, run_id, source_id],
    )
    return target, streamed, exact


def date_transform(
    db: duckdb.DuckDBPyConnection,
    catalog: str,
    stage: str,
    dataset: Dataset,
    stages: dict[str, str],
    template: str,
    run_id: str,
    progress: Callable[[str, str, dict], None] | None = None,
) -> None:
    spec = dataset.date_batch
    assert spec is not None
    relation = stages[spec.relation]
    column = quote(spec.date_column)
    limits = db.execute(f"""
        SELECT CAST(min({column}) AS DATE), CAST(max({column}) AS DATE),
               count(*) - count({column}), count(*)
        FROM {relation}
        """).fetchone()
    assert limits is not None
    first, last, nulls, rows = limits
    if not rows and spec.empty == "error":
        raise RunError("date_batch_empty_source")
    if nulls and spec.null_dates == "error":
        raise RunError("date_batch_null_dates")
    total = (last - first).days // spec.batch_days + 1 if first is not None else 0
    if total + int(bool(nulls and spec.null_dates == "include")) > spec.max_batches:
        raise RunError("date_batch_limit_exceeded")
    projection = ", ".join(f"CAST({quote(c.source)} AS {c.type})" for c in dataset.columns)
    batch_count = total + int(bool(nulls and spec.null_dates == "include"))
    for index in range(batch_count):
        lower = upper = None
        if index == total:
            predicate = f"{column} IS NULL"
            parameters = []
        else:
            lower = first + timedelta(days=index * spec.batch_days)
            if (date.max - lower).days < spec.batch_days:
                # DuckDB's DATE range extends beyond the Python date range.
                predicate = f"{column} >= ?::DATE AND {column} < (?::DATE + ?::INTEGER)"
                parameters = [lower, lower, spec.batch_days]
            else:
                upper = lower + timedelta(days=spec.batch_days)
                predicate = f"{column} >= ?::DATE AND {column} < ?::DATE"
                parameters = [lower, upper]
        query = template.replace(BATCH_FILTER, predicate)
        started = time.monotonic()
        inserted = db.execute(
            f"""
            INSERT INTO {stage}
            WITH {quote(spec.relation)} AS (SELECT * FROM {relation})
            SELECT {projection} FROM (\n{query}\n)
            """,
            parameters,
        ).fetchone()
        assert inserted is not None
        resources = db.execute("""
            SELECT sum(memory_usage_bytes),sum(temporary_storage_bytes) FROM duckdb_memory()
            """).fetchone()
        assert resources is not None
        duration = round((time.monotonic() - started) * 1000)
        db.execute(
            f"""
            INSERT INTO {catalog}.ops.date_batches VALUES (?, ?, ?, ?, coalesce(?::DATE, ?::DATE + ?::INTEGER), ?, ?, ?, ?)
            """,
            [
                run_id,
                dataset.id,
                index + 1,
                lower,
                upper,
                lower,
                spec.batch_days,
                inserted[0],
                duration,
                *resources,
            ],
        )
        if progress is not None:
            progress(
                "batch_prepared",
                dataset.id,
                {
                    "ordinal": index + 1,
                    "lower_date": str(lower) if lower else None,
                    "upper_date": str(upper) if upper else None,
                    "row_count": inserted[0],
                    "duration_ms": duration,
                    "memory_bytes": resources[0],
                    "temporary_bytes": resources[1],
                },
            )
