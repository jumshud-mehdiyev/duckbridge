"""Request execution and recovery across PostgreSQL and DuckDB commit boundaries."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from uuid import UUID, uuid4

import duckdb
import psycopg
from psycopg.types.json import Jsonb

from .config import ConfigError, Plan
from .metadata import (
    Connection,
    PipelineOptions,
    execution_claim,
    load_revision,
    pipeline_key,
    revision_options,
    workspace,
)
from .runner import native_keys, prepare_attempt, run_locked
from .serving import GoldSnapshot, read_published, refresh, reserve
from .storage import (
    BusyError,
    RunError,
    current_catalog,
    initialize,
    open_writer,
    records,
    workspace_lock,
)

SCHEDULE_PREFIX = "schedule:"
TERMINAL = {"SUCCESS", "FAILED"}


@dataclass(frozen=True)
class PendingServing:
    execution: dict
    options: PipelineOptions
    workspace_id: UUID
    schemas: GoldSnapshot


def request_key(value: str) -> str:
    if not 1 <= len(value) <= 200 or any(not char.isprintable() for char in value):
        raise ConfigError("invalid execution request key")
    return value


def lookup(pg: Connection, pipeline: str, key: str) -> dict | None:
    return pg.execute(
        """
        SELECT e.run_id, e.revision_id, e.state, e.diagnostic, e.started_at, e.finished_at,
               e.attempt_no, e.current_step, e.serving_receipt,
               r.pipeline_key, r.request_key
        FROM duckbridge_meta.execution_request r JOIN duckbridge_meta.pipeline_execution e
        USING (request_id)
        WHERE r.pipeline_key=%s AND r.request_key=%s
        ORDER BY e.attempt_no DESC LIMIT 1
        """,
        [pipeline, key],
    ).fetchone()


def identity(db: duckdb.DuckDBPyConnection) -> UUID:
    catalog = current_catalog(db)
    row = db.execute(f"SELECT workspace_id FROM {catalog}.ops.workspace_identity").fetchone()
    if row is None:
        raise RunError("workspace_identity_missing")
    return row[0]


def start(
    pg: Connection,
    pipeline: str,
    key: str,
    revision: UUID,
    workspace_id: UUID,
    *,
    run_id: UUID,
    queued_request: UUID | None = None,
) -> dict:
    request_id = queued_request or uuid4()
    with pg.transaction():
        pg.execute(
            "UPDATE duckbridge_meta.workspace SET duckdb_id=%s WHERE duckdb_id IS NULL",
            [
                workspace_id,
            ],
        )
        if workspace(pg)["duckdb_id"] != workspace_id:
            raise RunError("workspace_identity_mismatch")
        if queued_request is None:
            inserted = pg.execute(
                """
                INSERT INTO duckbridge_meta.execution_request
                    (request_id,pipeline_key,request_key,revision_id)
                VALUES (%s,%s,%s,%s) ON CONFLICT DO NOTHING RETURNING request_id
                """,
                [request_id, pipeline, key, revision],
            ).fetchone()
            if inserted is None:
                raise RunError("metadata_request_already_queued")
        pg.execute(
            """
            INSERT INTO duckbridge_meta.pipeline_execution
                (run_id, request_id, revision_id, state, attempt_no)
            SELECT %s,%s,%s,'RUNNING',COALESCE(max(attempt_no),0)+1
            FROM duckbridge_meta.pipeline_execution WHERE request_id=%s
            """,
            [run_id, request_id, revision, request_id],
        )
        pg.execute(
            """
            INSERT INTO duckbridge_meta.step_execution (run_id,revision_id,dataset_key,state)
            SELECT %s,revision_id,dataset_key,'UNOBSERVED' FROM duckbridge_meta.pipeline_step
            WHERE revision_id=%s
            """,
            [run_id, revision],
        )
    result = lookup(pg, pipeline, key)
    assert result is not None
    return result


def uncertain(pg: Connection, execution: dict, code: str) -> dict:
    # An existing mirrored receipt proves a local commit even if the file is offline.
    state = "PARTIAL" if execution["state"] == "PARTIAL" else "UNCERTAIN"
    try:
        pg.execute(
            """
            UPDATE duckbridge_meta.pipeline_execution SET state=%s, diagnostic=%s
            WHERE run_id=%s AND state NOT IN ('SUCCESS','FAILED')
            """,
            [state, code, execution["run_id"]],
        )
    except psycopg.Error:
        pass  # The outcome is returned to the operator even if PostgreSQL is down.
    return {**execution, "state": state, "diagnostic": code}


def finish_steps(
    pg: Connection,
    execution: dict,
    plan: Plan,
    local: dict,
    metrics: dict,
    *,
    published: bool,
    serving: bool = False,
) -> None:
    with pg.transaction():
        for key in plan.order:
            data = metrics.get(key, {})
            if published:
                state = "SUCCESS"
            elif key == local["dataset_id"]:
                state = "FAILED"
            else:
                state = "ROLLED_BACK" if data else "UNOBSERVED"
            pg.execute(
                """
                UPDATE duckbridge_meta.step_execution
                SET state=%s,row_count=%s,streamed_count=%s,source_count=%s,duration_ms=%s,
                    diagnostic=%s
                WHERE run_id=%s AND dataset_key=%s
                """,
                [
                    state,
                    data.get("row_count"),
                    data.get("streamed_count"),
                    data.get("source_count"),
                    data.get("duration_ms"),
                    local["diagnostic"] if state == "FAILED" else None,
                    execution["run_id"],
                    key,
                ],
            )
        pg.execute(
            """
            UPDATE duckbridge_meta.pipeline_execution
            SET state=%s, diagnostic=%s, current_step=%s,
                finished_at=CASE WHEN %s THEN NULL ELSE clock_timestamp() END WHERE run_id=%s
            """,
            [
                "PARTIAL" if serving else ("SUCCESS" if published else "FAILED"),
                "serving_pending" if serving else local["diagnostic"],
                "@serving" if serving else None,
                serving,
                execution["run_id"],
            ],
        )


def settle(
    pg: Connection,
    db: duckdb.DuckDBPyConnection,
    execution: dict,
    plan: Plan,
    options: PipelineOptions,
    *,
    abandon_missing_attempt: bool = False,
) -> dict | PendingServing:
    """Mirror durable evidence while the workspace is locked and no transaction is open."""
    run_id = execution["run_id"]
    catalog = current_catalog(db)
    receipts = records(
        db.execute(
            f"""
        SELECT config_digest,sql_digest,recorded_at FROM {catalog}.ops.publication_receipts
        WHERE run_id=?
        """,
            [run_id.hex],
        )
    )
    local_runs = records(
        db.execute(
            f"""
        SELECT status,dataset_id,diagnostic,config_digest,sql_digest FROM {catalog}.ops.runs
        WHERE run_id=?
        """,
            [run_id.hex],
        )
    )
    if abandon_missing_attempt:
        marker = db.execute(
            f"""SELECT 1 FROM {catalog}.ops.publications WHERE run_id=?
                UNION ALL SELECT 1 FROM {catalog}.ops.checkpoints WHERE run_id=? LIMIT 1""",
            [run_id.hex, run_id.hex],
        ).fetchone()
        if local_runs or receipts or marker or execution["state"] == "PARTIAL":
            raise RunError("missing_attempt_resolution_has_native_evidence")
        with pg.transaction():
            if (
                pg.execute(
                    "SELECT 1 FROM duckbridge_meta.publication_receipt WHERE run_id=%s", [run_id]
                ).fetchone()
                or execution["serving_receipt"] is not None
                or pg.execute(
                    """SELECT 1 FROM duckbridge_meta.step_execution
                       WHERE run_id=%s AND state <> 'UNOBSERVED' LIMIT 1""",
                    [run_id],
                ).fetchone()
            ):
                raise RunError("missing_attempt_resolution_has_metadata_evidence")
            pg.execute(
                """
                UPDATE duckbridge_meta.pipeline_execution
                SET state='FAILED', diagnostic='operator_abandoned_missing_attempt',
                    finished_at=clock_timestamp(), current_step=NULL
                WHERE run_id=%s
            """,
                [run_id],
            )
        result = lookup(pg, execution["pipeline_key"], execution["request_key"])
        assert result is not None
        return result
    if not local_runs:
        return uncertain(pg, execution, "local_attempt_missing")
    local = local_runs[0]
    if (local["config_digest"], local["sql_digest"]) != (plan.config_digest, plan.sql_digest):
        return uncertain(pg, execution, "local_plan_mismatch")
    metrics = {
        row["dataset_id"]: row
        for row in records(
            db.execute(
                f"""
        SELECT dataset_id,row_count,streamed_count,source_count,duration_ms
        FROM {catalog}.ops.datasets WHERE run_id=?
        """,
                [run_id.hex],
            )
        )
    }
    if receipts:
        receipt = receipts[0]
        if local["status"] != "succeeded" or (receipt["config_digest"], receipt["sql_digest"]) != (
            plan.config_digest,
            plan.sql_digest,
        ):
            return uncertain(pg, execution, "publication_receipt_mismatch")
        # Persist the verified publication separately from step finalization. A failure
        # in the second transaction can therefore be reported as PARTIAL and retried.
        try:
            with pg.transaction():
                pg.execute(
                    """
                    INSERT INTO duckbridge_meta.publication_receipt VALUES
                        (%s,%s,%s,%s,%s,clock_timestamp()) ON CONFLICT (run_id) DO NOTHING
                    """,
                    [
                        run_id,
                        identity(db),
                        receipt["config_digest"],
                        receipt["sql_digest"],
                        receipt["recorded_at"],
                    ],
                )
                pg.execute(
                    """
                    UPDATE duckbridge_meta.pipeline_execution
                    SET state='PARTIAL', current_step=NULL, diagnostic='step_finalization_pending' WHERE run_id=%s
                    """,
                    [run_id],
                )
        except psycopg.Error:
            return uncertain(pg, execution, "metadata_receipt_pending")
        execution = {**execution, "state": "PARTIAL"}
        if set(metrics) != set(plan.order):
            return uncertain(pg, execution, "publication_step_evidence_missing")
    elif execution["state"] == "PARTIAL" or local["status"] not in {"failed", "abandoned"}:
        return uncertain(pg, execution, "publication_outcome_unverified")
    serving = bool(receipts) and options.serving_target is not None
    try:
        finish_steps(pg, execution, plan, local, metrics, published=bool(receipts), serving=serving)
        if serving:
            try:
                schemas = read_published(db, plan, options, run_id.hex)
            except RunError as exc:
                return uncertain(pg, execution, str(exc))
            return PendingServing(execution, options, identity(db), schemas)
        result = lookup(pg, execution["pipeline_key"], execution["request_key"])
    except psycopg.Error:
        # The final transaction may have committed before losing its acknowledgment.
        return uncertain(pg, execution, "metadata_finalization_pending")
    assert result is not None
    return result


def finish_serving(pg: Connection, plan: Plan, outcome: dict | PendingServing) -> dict:
    if not isinstance(outcome, PendingServing):
        return outcome
    execution = {**outcome.execution, "current_step": "@serving"}
    try:
        receipt = refresh(plan, outcome.options, outcome.workspace_id, outcome.schemas)
    except RunError as exc:
        return uncertain(pg, execution, str(exc))
    try:
        pg.execute(
            """
            UPDATE duckbridge_meta.pipeline_execution
            SET state='SUCCESS', diagnostic=NULL, current_step=NULL, finished_at=clock_timestamp(),
                serving_receipt=%s
            WHERE run_id=%s AND state='PARTIAL'
        """,
            [Jsonb(receipt), execution["run_id"]],
        )
        result = lookup(pg, execution["pipeline_key"], execution["request_key"])
    except psycopg.Error:
        return uncertain(pg, execution, "serving_finalization_pending")
    assert result is not None
    return result


def serve_current(
    pg: Connection, pipeline: str, revision: UUID | None, *, validate_only: bool
) -> dict:
    with execution_claim(pg):
        key, plan = load_revision(pg, pipeline, revision)
        options = revision_options(pg, key)
        if options.serving_target is None:
            raise RunError("serving_target_unconfigured")
        bound = workspace(pg)["duckdb_id"]
        with workspace_lock(plan.path):
            if not plan.path.is_file():
                raise RunError("metadata_workspace_missing")
            with open_writer(plan) as db:
                workspace_id = identity(db)
                if bound is not None and bound != workspace_id:
                    raise RunError("workspace_identity_mismatch")
                schemas = read_published(db, plan, options)
                if not validate_only:
                    initialize(db)
                    db.begin()
                    try:
                        reserve(db, plan, options)
                        db.commit()
                    except BaseException:
                        db.rollback()
                        raise
            return refresh(plan, options, workspace_id, schemas, validate_only=validate_only)


def execute(
    pg: Connection,
    pipeline: str,
    key: str,
    *,
    after_publication: Callable[[], None] | None = None,
    observer: Callable[[dict], Callable] | None = None,
) -> dict:
    pipeline, key = pipeline_key(pipeline), request_key(key)
    existing = lookup(pg, pipeline, key)
    if existing:
        return existing
    with execution_claim(pg):
        existing = lookup(pg, pipeline, key)
        if existing:
            return existing
        pending = pg.execute(
            """
            SELECT revision_id FROM duckbridge_meta.execution_request
            WHERE pipeline_key=%s AND request_key=%s
            """,
            [pipeline, key],
        ).fetchone()
        if pending:
            return {**pending, "state": "QUEUED", "pipeline_key": pipeline, "request_key": key}
        if key.startswith(SCHEDULE_PREFIX):
            raise ConfigError("schedule request keys are reserved")
        # Keep the Gold revision available for pending serving reconciliation.
        if pg.execute("""
            SELECT 1 FROM duckbridge_meta.pipeline_execution e
            JOIN duckbridge_meta.revision r USING (revision_id)
            WHERE e.state IN ('RUNNING','UNCERTAIN','PARTIAL') AND r.serving_target IS NOT NULL
            LIMIT 1
        """).fetchone():
            raise RunError("serving_reconciliation_required")
        revision, plan = load_revision(pg, pipeline)
        return execute_locked(
            pg,
            pipeline,
            key,
            revision,
            plan,
            after_publication=after_publication,
            observer=observer,
        )


def execute_locked(
    pg: Connection,
    pipeline: str,
    key: str,
    revision: UUID,
    plan: Plan,
    *,
    queued_request: UUID | None = None,
    observer: Callable[[dict], Callable] | None = None,
    after_publication: Callable[[], None] | None = None,
) -> dict:
    bound = workspace(pg)["duckdb_id"]
    if bound is not None and not plan.path.is_file():
        raise RunError("metadata_workspace_missing")
    options = revision_options(pg, revision)
    with workspace_lock(plan.path):
        with open_writer(plan, native_import=bool(native_keys(plan))) as db:
            if bound is not None and identity(db) != bound:
                raise RunError("workspace_identity_mismatch")
            initialize(db)
            run_id = uuid4()
            prepare_attempt(db, plan, run_id.hex)
            execution = start(
                pg,
                pipeline,
                key,
                revision,
                identity(db),
                run_id=run_id,
                queued_request=queued_request,
            )

            def reserve_gold() -> None:
                reserve(db, plan, options)

            try:
                try:
                    run_id = execution["run_id"].hex
                    progress = observer(execution) if observer is not None else None
                    if options.serving_target is not None:
                        run_locked(db, plan, run_id, before_commit=reserve_gold, progress=progress)
                    elif progress is not None:
                        run_locked(db, plan, run_id, progress=progress)
                    else:
                        run_locked(db, plan, run_id)
                except RunError:
                    pass
                else:
                    if after_publication is not None:
                        after_publication()
                outcome = settle(pg, db, execution, plan, options)
            except (OSError, duckdb.Error, psycopg.Error):
                # Do not inspect an ambiguous commit on the same connection.
                return uncertain(pg, execution, "local_reconciliation_required")
        return finish_serving(pg, plan, outcome)


def reconcile(
    pg: Connection, pipeline: str, key: str, *, abandon_missing_attempt: UUID | None = None
) -> dict:
    pipeline, key = pipeline_key(pipeline), request_key(key)
    with execution_claim(pg):
        return reconcile_locked(pg, pipeline, key, abandon_missing_attempt=abandon_missing_attempt)


def reconcile_locked(
    pg: Connection, pipeline: str, key: str, *, abandon_missing_attempt: UUID | None = None
) -> dict:
    execution = lookup(pg, pipeline, key)
    if execution is None:
        raise RunError("metadata_request_not_found")
    if abandon_missing_attempt is not None and (
        execution["run_id"] != abandon_missing_attempt
        or execution["state"] != "UNCERTAIN"
        or execution["diagnostic"] != "local_attempt_missing"
    ):
        raise RunError("missing_attempt_resolution_requires_matching_uncertain_run")
    if execution["state"] in TERMINAL:
        return execution
    _, plan = load_revision(pg, pipeline, execution["revision_id"])
    bound = workspace(pg)["duckdb_id"]
    if not plan.path.is_file():
        return uncertain(pg, execution, "metadata_workspace_missing")
    options = revision_options(pg, execution["revision_id"])
    try:
        with workspace_lock(plan.path):
            with open_writer(plan) as db:
                if bound is None or identity(db) != bound:
                    return uncertain(pg, execution, "workspace_identity_mismatch")
                # Once both locks are held, a local running attempt is abandoned.
                initialize(db)
                outcome = settle(
                    pg,
                    db,
                    execution,
                    plan,
                    options,
                    abandon_missing_attempt=abandon_missing_attempt is not None,
                )
            return finish_serving(pg, plan, outcome)
    except BusyError:
        # A disconnected worker may still own the DuckDB lock.
        raise
    except RunError:
        if abandon_missing_attempt is not None:
            raise
        return uncertain(pg, execution, "metadata_workspace_unavailable")
    except (OSError, duckdb.Error):
        return uncertain(pg, execution, "metadata_workspace_unavailable")


def history(pg: Connection, pipeline: str, limit: int) -> list[dict]:
    return pg.execute(
        """
        SELECT e.*,r.request_key,
               (SELECT count(*) FROM duckbridge_meta.step_execution s
                WHERE s.run_id=e.run_id AND s.state IN ('SUCCESS','PREPARED')) AS completed_steps,
               (SELECT jsonb_agg(to_jsonb(s) ORDER BY p.ordinal)
                FROM duckbridge_meta.step_execution s JOIN duckbridge_meta.pipeline_step p
                USING (revision_id,dataset_key) WHERE s.run_id=e.run_id) AS steps,
               (SELECT jsonb_agg(to_jsonb(event) ORDER BY event.event_id)
                FROM (SELECT event_id,dataset_key,event_kind,fields,observed_at
                      FROM duckbridge_meta.execution_event event
                      WHERE event.run_id=e.run_id ORDER BY event.event_id DESC LIMIT 20) event)
                  AS recent_events,
               (SELECT to_jsonb(receipt) FROM duckbridge_meta.publication_receipt receipt
                WHERE receipt.run_id=e.run_id) AS receipt
        FROM duckbridge_meta.pipeline_execution e JOIN duckbridge_meta.execution_request r
        USING (request_id)
        WHERE r.pipeline_key=%s ORDER BY e.started_at DESC,e.run_id DESC LIMIT %s
        """,
        [pipeline_key(pipeline), limit],
    ).fetchall()
