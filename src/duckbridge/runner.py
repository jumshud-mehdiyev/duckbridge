from __future__ import annotations

import errno
import time
from collections.abc import Callable
from datetime import UTC, datetime
from uuid import uuid4

import duckdb
import psycopg

from .config import Dataset, Plan, Rule, quote
from .extract import extract
from .native_extract import extract_native, literal, prepare_extension
from .scratch import native_scratch
from .serving_contract import protect, published_gold
from .storage import RunError, current_catalog, initialize, seal, writer
from .strategies import apply_changes, date_transform, target_name


def scalar(db: duckdb.DuckDBPyConnection, query: str) -> int:
    row = db.execute(query).fetchone()
    if row is None or type(row[0]) is not int or row[0] < 0 or len(row) != 1:
        raise RunError("invalid_quality_result")
    return row[0]


def violations(
    db: duckdb.DuckDBPyConnection, stage: str, rule: Rule, rows: int, query: str | None
) -> tuple[bool, int]:
    if rule.kind == "row_count":
        return (
            (rule.minimum is None or rows >= rule.minimum)
            and (rule.maximum is None or rows <= rule.maximum)
        ), rows
    if rule.kind == "not_null":
        predicates = " OR ".join(f"{quote(column)} IS NULL" for column in rule.columns)
        observed = scalar(db, f"SELECT count(*) FROM {stage} WHERE {predicates}")
    elif rule.kind == "unique":
        columns = ", ".join(map(quote, rule.columns))
        observed = scalar(
            db,
            f"""
            SELECT count(*) FROM (
                SELECT {columns} FROM {stage} GROUP BY {columns} HAVING count(*) > 1
            )
            """,
        )
    else:
        assert query is not None
        cursor = db.execute(
            f"WITH candidate AS (SELECT * FROM {stage}) SELECT * FROM (\n{query}\n) LIMIT 2"
        )
        result = cursor.fetchmany(2)
        if (
            len(result) != 1
            or len(result[0]) != 1
            or type(result[0][0]) is not int
            or result[0][0] < 0
            or result[0][0] > 2**63 - 1
        ):
            raise RunError("invalid_quality_result")
        observed = result[0][0]
    return observed == 0, observed


def transform(
    db: duckdb.DuckDBPyConnection,
    stage: str,
    dataset: Dataset,
    stages: dict[str, str],
    query: str,
) -> None:
    bindings = ", ".join(
        f"{quote(dep)} AS (SELECT * FROM {stages[dep]})" for dep in dataset.depends_on
    )
    columns = ", ".join(f"CAST({quote(c.source)} AS {c.type})" for c in dataset.columns)
    db.execute(f"INSERT INTO {stage} WITH {bindings} SELECT {columns} FROM (\n{query}\n)")


def record_metrics(
    db: duckdb.DuckDBPyConnection, catalog: str, datasets: list[tuple], rules: list[tuple]
) -> None:
    if datasets:
        db.executemany(
            f"INSERT INTO {catalog}.ops.datasets VALUES (?, ?, ?, ?, ?, ?, ?, ?)", datasets
        )
    if rules:
        db.executemany(f"INSERT INTO {catalog}.ops.rules VALUES (?, ?, ?, ?, ?, ?)", rules)


def diagnostic(exc: Exception, phase: str) -> str:
    if isinstance(exc, RunError):
        return str(exc)
    if isinstance(exc, psycopg.errors.QueryCanceled):
        return "source_statement_timeout"
    if isinstance(exc, psycopg.Error):
        return "source_database_error"
    if isinstance(exc, OSError) and exc.errno in {errno.ENOSPC, errno.EDQUOT}:
        return "workspace_disk_exhausted"
    if isinstance(exc, duckdb.OutOfMemoryException):
        # DuckDB uses the same exception for exhausted spill and memory budgets.
        if "max_temp_directory_size" in str(exc):
            return "workspace_spill_exhausted"
        return "workspace_memory_exhausted"
    return f"{phase}_failed"


def preload_native(
    db: duckdb.DuckDBPyConnection,
    plan: Plan,
    key: str,
    stage: str,
) -> tuple[int, int | None]:
    dataset = plan.datasets[key]
    spec = dataset.extract
    extension = plan.postgres_extension
    assert spec is not None and extension is not None
    with native_scratch(plan.path) as (directory, lease_fd):
        extension_path = prepare_extension(extension, directory)
        artifact = directory / "candidate.duckdb"
        counts = extract_native(
            artifact,
            extension_path,
            extension,
            plan.workspace,
            dataset,
            plan.sources[spec.connection],
            plan.remote_queries.get(key),
            lease_fd=lease_fd,
        )
        alias = f"native_{uuid4().hex}"
        db.execute(f"ATTACH {literal(str(artifact))} AS {alias} (READ_ONLY)")
        db.execute(f"CREATE TABLE {stage} AS FROM {alias}.main.{quote(key)}")
        # On an import error, rollback also removes the attachment. Executing a
        # DETACH in an aborted transaction would hide the import diagnostic.
        db.execute(f"DETACH {alias}")
    return counts


def require_columns(db: duckdb.DuckDBPyConnection, stage: str, dataset: Dataset) -> None:
    for column in dataset.columns:
        if not column.nullable:
            db.execute(f"ALTER TABLE {stage} ALTER {quote(column.target)} SET NOT NULL")


def promote(db: duckdb.DuckDBPyConnection, catalog: str, stage: str, dataset: Dataset) -> None:
    require_columns(db, stage, dataset)
    db.execute(f"DROP TABLE IF EXISTS {target_name(catalog, dataset)}")
    db.execute(f"ALTER TABLE {stage} RENAME TO {quote(dataset.table)}")


def native_keys(plan: Plan) -> set[str]:
    return {
        key
        for key, dataset in plan.datasets.items()
        if dataset.extract is not None and dataset.extract.engine != "psycopg"
    }


def run(
    plan: Plan,
    *,
    before_commit: Callable[[], None] | None = None,
    progress: Callable[[str, str, dict], None] | None = None,
) -> str:
    with writer(plan, native_import=bool(native_keys(plan))) as db:
        initialize(db)
        return run_locked(db, plan, uuid4().hex, before_commit=before_commit, progress=progress)


def prepare_attempt(db: duckdb.DuckDBPyConnection, plan: Plan, run_id: str) -> None:
    """Persist native evidence before an orchestrated attempt becomes visible."""
    catalog = current_catalog(db)
    db.execute(
        f"""
        INSERT INTO {catalog}.ops.runs (run_id, status, started_at, config_digest, sql_digest,
                              duckdb_version, psycopg_version)
        VALUES (?, 'running', ?, ?, ?, ?, ?) ON CONFLICT (run_id) DO NOTHING
        """,
        [
            run_id,
            datetime.now(UTC),
            plan.config_digest,
            plan.sql_digest,
            duckdb.__version__,
            psycopg.__version__,
        ],
    )


def run_locked(
    db: duckdb.DuckDBPyConnection,
    plan: Plan,
    run_id: str,
    *,
    before_commit: Callable[[], None] | None = None,
    progress: Callable[[str, str, dict], None] | None = None,
) -> str:
    """Execute with exclusive workspace ownership already held by the caller."""
    started = time.monotonic()
    native = native_keys(plan)
    catalog = current_catalog(db)
    prepare_attempt(db, plan, run_id)
    dataset_metrics: list[tuple] = []
    rule_metrics: list[tuple] = []
    # Full refresh candidates live in their final schema inside the publication
    # transaction. An interrupted run can leave an attempt but no durable candidates.
    token = uuid4().hex
    stages = {}
    for index, key in enumerate(plan.order):
        dataset = plan.datasets[key]
        schema = (
            "temp.main"
            if dataset.extract is not None and dataset.extract.changes is not None
            else f"{catalog}.{quote(dataset.layer)}"
        )
        stages[key] = f"{schema}.{quote(f'_duckbridge_stage_{token}_{index}')}"
    native_counts = {}
    native_duration = {}
    current = None
    phase = "staging"
    transaction_started = False
    try:
        db.begin()
        transaction_started = True
        for current in plan.order:
            if current in native:
                if progress is not None:
                    progress("step_started", current, {"phase": "native_extraction"})
                phase = "extraction"
                native_started = time.monotonic()
                native_counts[current] = preload_native(db, plan, current, stages[current])
                native_duration[current] = time.monotonic() - native_started
        if native:
            seal(db)
        for current in plan.order:
            if progress is not None:
                progress("step_started", current, {"phase": "dataset"})
            dataset_started = time.monotonic()
            dataset = plan.datasets[current]
            stage = stages[current]
            streamed = source_count = None
            changes = dataset.extract is not None and dataset.extract.changes is not None
            if current in native:
                streamed, source_count = native_counts[current]
            else:
                fields = ", ".join(f"{quote(c.target)} {c.type}" for c in dataset.columns)
                phase = "staging"
                kind = "TEMP TABLE" if changes else "TABLE"
                db.execute(f"CREATE {kind} {stage} ({fields})")
                if dataset.extract:
                    phase = "extraction"
                    if changes:
                        stage, streamed, source_count = apply_changes(
                            db,
                            catalog,
                            plan,
                            dataset,
                            stage,
                            run_id,
                        )
                        stages[current] = stage
                    else:
                        streamed, source_count = extract(
                            db, stage, dataset, plan.sources[dataset.extract.connection]
                        )
                else:
                    phase = "transformation"
                    if dataset.date_batch is not None:
                        date_transform(
                            db,
                            catalog,
                            stage,
                            dataset,
                            stages,
                            plan.queries[current, ""],
                            run_id,
                            progress,
                        )
                    else:
                        transform(db, stage, dataset, stages, plan.queries[current, ""])
            phase = "quality"
            rows = scalar(db, f"SELECT count(*) FROM {stage}")
            dataset_metrics.append(
                (
                    run_id,
                    current,
                    dataset.layer,
                    dataset.table,
                    rows,
                    streamed,
                    source_count,
                    round(
                        (time.monotonic() - dataset_started + native_duration.get(current, 0))
                        * 1000
                    ),
                )
            )
            if streamed is not None:
                observed = streamed if changes else rows
                passed = observed == streamed and (source_count is None or source_count == observed)
                rule_metrics.append((run_id, current, "@reconciliation", passed, True, observed))
                if not passed:
                    raise RunError("row_count_reconciliation_failed")
            required = [c.target for c in dataset.columns if not c.nullable]
            rules = list(dataset.rules)
            if required:
                rules.insert(
                    0,
                    Rule.model_construct(
                        id="@nullability", kind="not_null", columns=required, blocking=True
                    ),
                )
            failures = []
            for rule in rules:
                passed, observed = violations(
                    db, stage, rule, rows, plan.queries.get((current, rule.id))
                )
                rule_metrics.append((run_id, current, rule.id, passed, rule.blocking, observed))
                if not passed and rule.blocking:
                    failures.append(rule.id)
            dataset_metrics[-1] = (
                *dataset_metrics[-1][:-1],
                round(
                    (time.monotonic() - dataset_started + native_duration.get(current, 0)) * 1000
                ),
            )
            if failures:
                raise RunError("blocking_quality_failure")
            if progress is not None:
                progress(
                    "step_prepared",
                    current,
                    {
                        "row_count": rows,
                        "streamed_count": streamed,
                        "source_count": source_count,
                        "duration_ms": dataset_metrics[-1][-1],
                    },
                )
        current = None
        phase = "publication"
        for key in plan.order:
            dataset = plan.datasets[key]
            if dataset.extract is None or dataset.extract.changes is None:
                promote(db, catalog, stages[key], dataset)
                if dataset.layer == "raw":
                    db.execute(
                        f"""
                        DELETE FROM {catalog}.ops.checkpoints WHERE layer = ? AND target_table = ?
                        """,
                        [dataset.layer, dataset.table],
                    )
            db.execute(
                f"""
                INSERT OR REPLACE INTO {catalog}.ops.publications VALUES (?, ?, ?, ?)
                """,
                [dataset.layer, dataset.table, key, run_id],
            )
        protect(db, published_gold(plan))
        record_metrics(db, catalog, dataset_metrics, rule_metrics)
        db.execute(
            f"""
            UPDATE {catalog}.ops.runs SET status = 'succeeded', finished_at = ?,
                duration_ms = ? WHERE run_id = ?
            """,
            [datetime.now(UTC), round((time.monotonic() - started) * 1000), run_id],
        )
        db.execute(
            f"""INSERT INTO {catalog}.ops.publication_receipts
                (run_id, config_digest, sql_digest, recorded_at)
                VALUES (?, ?, ?, ?)""",
            [run_id, plan.config_digest, plan.sql_digest, datetime.now(UTC)],
        )
        if before_commit is not None:
            phase = "pre_commit"
            before_commit()
    except (Exception, KeyboardInterrupt) as exc:
        if transaction_started:
            db.rollback()
        code = "run_cancelled" if isinstance(exc, KeyboardInterrupt) else diagnostic(exc, phase)
        if progress is not None and current is not None:
            progress("step_failed", current, {"diagnostic": code, "phase": phase})
        db.begin()
        try:
            record_metrics(db, catalog, dataset_metrics, rule_metrics)
            db.execute(
                f"""
                UPDATE {catalog}.ops.runs SET status = 'failed', finished_at = ?, duration_ms = ?,
                    diagnostic = ?, dataset_id = ? WHERE run_id = ?
                """,
                [
                    datetime.now(UTC),
                    round((time.monotonic() - started) * 1000),
                    code,
                    current,
                    run_id,
                ],
            )
            db.commit()
        except BaseException:
            db.rollback()
            raise
        if isinstance(exc, KeyboardInterrupt):
            raise
        raise RunError(code) from None
    # If commit acknowledgment is ambiguous, leave the durable status authoritative.
    db.commit()
    return run_id
