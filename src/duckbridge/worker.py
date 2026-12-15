"""One-shot request scheduling, recovery, retry selection, and operational audit."""

from __future__ import annotations

import json
import sys
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from uuid import UUID, uuid4
from zoneinfo import ZoneInfo

import psycopg
from psycopg.types.json import Jsonb

from .config import ConfigError
from .metadata import (
    Connection,
    Schedule,
    execution_claim,
    load_revision,
    pipeline_key,
    schedule_for,
)
from .orchestration import SCHEDULE_PREFIX, TERMINAL, execute_locked, reconcile_locked, request_key
from .scratch import cleanup_scratch
from .storage import RunError

type Outcome = dict


def window_day(policy: Schedule, utc: datetime) -> date | None:
    local = utc.astimezone(ZoneInfo(policy.timezone))
    day = local.date()
    start, end = policy.window_start, policy.window_end
    if start is None or end is None:
        return day
    wall = local.strftime("%H:%M")
    if start < end:
        return day if start <= wall < end else None
    if wall >= start:
        return day
    return day - timedelta(days=1) if wall < end else None


def enqueue(
    pg: Connection,
    pipeline: str,
    key: str,
    correlation: str | None = None,
    *,
    daily_revision: UUID | None = None,
) -> dict:
    pipeline, key = pipeline_key(pipeline), request_key(key)
    if daily_revision is None and key.startswith(SCHEDULE_PREFIX):
        raise ConfigError("schedule request keys are reserved")
    correlation = request_key(correlation if correlation is not None else key)
    pg.execute(
        """
        INSERT INTO duckbridge_meta.execution_request
            (request_id,pipeline_key,request_key,correlation_key,revision_id,queued)
        SELECT %s,pipeline_key,%s,%s,active_revision,true FROM duckbridge_meta.pipeline
        WHERE pipeline_key=%s AND active_revision IS NOT NULL
            AND (%s::uuid IS NULL OR active_revision=%s::uuid)
        ON CONFLICT (pipeline_key,request_key) DO NOTHING
        """,
        [uuid4(), key, correlation, pipeline, daily_revision, daily_revision],
    )
    result = pg.execute(
        """
        SELECT request_id,revision_id,queued,correlation_key
        FROM duckbridge_meta.execution_request WHERE pipeline_key=%s AND request_key=%s
        """,
        [pipeline, key],
    ).fetchone()
    if result is None:
        raise RunError("metadata_revision_not_found")
    if not result["queued"] or result["correlation_key"] != correlation:
        raise RunError("metadata_request_key_conflict")
    return {
        "status": "submitted",
        "request_id": result["request_id"],
        "revision_id": result["revision_id"],
    }


def submit_event(
    pg: Connection,
    pipeline: str,
    dependency: str,
    event_id: str,
    correlation: str,
    succeeded: bool,
) -> dict:
    pipeline, dependency = pipeline_key(pipeline), pipeline_key(dependency)
    event_id, correlation = request_key(event_id), request_key(correlation)
    with pg.transaction():
        pg.execute(
            """
            INSERT INTO duckbridge_meta.external_event
                (pipeline_key,dependency_key,event_id,correlation_key,succeeded)
            VALUES (%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING
            """,
            [pipeline, dependency, event_id, correlation, succeeded],
        )
        row = pg.execute(
            """
            SELECT correlation_key,succeeded FROM duckbridge_meta.external_event
            WHERE pipeline_key=%s AND dependency_key=%s AND event_id=%s
            """,
            [pipeline, dependency, event_id],
        ).fetchone()
        if row != {"correlation_key": correlation, "succeeded": succeeded}:
            raise RunError("metadata_event_id_conflict")
    return {"status": "event_recorded"}


def log_event(pg: Connection, execution: dict, kind: str, step: str | None, fields: dict) -> None:
    payload = {
        "time": datetime.now(UTC).isoformat(),
        "pipeline": execution["pipeline_key"],
        "run_id": str(execution["run_id"]),
        "step": step,
        "event": kind,
        **fields,
    }
    try:
        print(json.dumps(payload), file=sys.stderr, flush=True)
    except OSError:
        pass
    if pg.closed:
        return
    try:
        with pg.transaction():
            pg.execute(
                """
                INSERT INTO duckbridge_meta.execution_event (run_id,dataset_key,event_kind,fields)
                VALUES (%s,%s,%s,%s)
                """,
                [execution["run_id"], step, kind, Jsonb(fields)],
            )
            if kind == "step_started":
                pg.execute(
                    """
                    UPDATE duckbridge_meta.pipeline_execution SET current_step=%s WHERE run_id=%s
                    """,
                    [step, execution["run_id"]],
                )
                pg.execute(
                    """
                    UPDATE duckbridge_meta.step_execution SET state='RUNNING'
                    WHERE run_id=%s AND dataset_key=%s
                    """,
                    [execution["run_id"], step],
                )
            if kind == "step_prepared":
                pg.execute(
                    """
                    UPDATE duckbridge_meta.step_execution
                    SET state='PREPARED',row_count=%s,streamed_count=%s,source_count=%s,duration_ms=%s
                    WHERE run_id=%s AND dataset_key=%s
                    """,
                    [
                        fields["row_count"],
                        fields["streamed_count"],
                        fields["source_count"],
                        fields["duration_ms"],
                        execution["run_id"],
                        step,
                    ],
                )
    except psycopg.Error:
        # Observability is advisory. The locked local publication and receipt
        # remain authoritative if PostgreSQL disconnects here.
        pass


def observe(pg: Connection, execution: dict):
    log_event(pg, execution, "attempt_started", None, {"attempt_no": execution["attempt_no"]})

    def record(kind: str, step: str, fields: dict) -> None:
        log_event(pg, execution, kind, step, fields)

    return record


def prune_logs(pg: Connection) -> None:
    pg.execute("""
        DELETE FROM duckbridge_meta.execution_event WHERE event_id IN (
            SELECT event.event_id FROM duckbridge_meta.execution_event event
            JOIN duckbridge_meta.pipeline_execution e USING (run_id)
            JOIN duckbridge_meta.revision r USING (revision_id)
            WHERE e.state IN ('SUCCESS','FAILED')
                AND event.observed_at < clock_timestamp() -
                    make_interval(days => COALESCE((r.schedule_options->>'log_retention_days')::int, 30))
            ORDER BY event.event_id LIMIT 1000
        )
        """)


def enqueue_daily(pg: Connection, selected: str | None, now: datetime) -> None:
    active = pg.execute(
        """
        SELECT pipeline_key,active_revision FROM duckbridge_meta.pipeline
        WHERE active_revision IS NOT NULL AND (%s::text IS NULL OR pipeline_key=%s)
        ORDER BY pipeline_key
        """,
        [selected, selected],
    ).fetchall()
    for row in active:
        policy = schedule_for(pg, row["active_revision"])
        slot = window_day(policy, now)
        if policy.enqueue_daily and slot is not None:
            # A concurrent activation can change the configuration. Leave that slot
            # for the next tick instead of queuing a different revision.
            try:
                enqueue(
                    pg,
                    row["pipeline_key"],
                    f"{SCHEDULE_PREFIX}{slot}",
                    str(slot),
                    daily_revision=row["active_revision"],
                )
            except RunError as exc:
                if str(exc) == "metadata_request_key_conflict":
                    # A v0.1.0 manual request already owns this immutable key.
                    print(
                        json.dumps(
                            {
                                "event": "daily_key_collision",
                                "pipeline": row["pipeline_key"],
                                "slot": str(slot),
                            }
                        ),
                        file=sys.stderr,
                    )
                elif str(exc) != "metadata_revision_not_found":
                    raise


def recover(pg: Connection) -> Outcome | None:
    unresolved = pg.execute("""
        SELECT r.pipeline_key,r.request_key
        FROM duckbridge_meta.execution_request r
        JOIN duckbridge_meta.pipeline_execution e USING (request_id)
        WHERE e.state IN ('RUNNING','PARTIAL','UNCERTAIN')
        ORDER BY e.started_at,e.run_id LIMIT 101
        """).fetchall()
    for row in unresolved[:100]:
        result = reconcile_locked(pg, row["pipeline_key"], row["request_key"])
        log_event(
            pg,
            result,
            "reconciled",
            None,
            {
                "state": result["state"],
                "diagnostic": result["diagnostic"],
            },
        )
        if result["state"] not in TERMINAL:
            return result
    if len(unresolved) > 100:
        return {"state": "UNCERTAIN", "diagnostic": "reconciliation_backlog"}
    return None


def eligible_request(pg: Connection, selected: str | None, now: datetime) -> dict | None:
    # A backlog of requests outside their windows must not be buffered in Python.
    with pg.transaction(), pg.cursor(name="duckbridge_eligible_requests") as queue:
        queue.itersize = 100
        queue.execute(
            """
            SELECT r.*, latest.state,latest.attempt_no,latest.diagnostic,latest.finished_at
            FROM duckbridge_meta.execution_request r
            JOIN duckbridge_meta.revision v USING (revision_id)
            LEFT JOIN LATERAL (
                SELECT state,attempt_no,diagnostic,finished_at
                FROM duckbridge_meta.pipeline_execution e WHERE e.request_id=r.request_id
                ORDER BY attempt_no DESC LIMIT 1
            ) latest ON true
            WHERE r.queued AND (%s::text IS NULL OR r.pipeline_key=%s)
                AND (latest.state IS NULL OR (
                    latest.state='FAILED' AND
                    latest.attempt_no < COALESCE((v.schedule_options->>'max_attempts')::int,1) AND
                    (v.schedule_options->'retry_on') ? latest.diagnostic
                ))
            ORDER BY r.requested_at,r.request_id
            """,
            [selected, selected],
        )
        for row in queue:
            policy = schedule_for(pg, row["revision_id"])
            if window_day(policy, now) is None:
                continue
            if row["state"] == "FAILED" and (
                row["diagnostic"] not in policy.retry_on
                or row["finished_at"] is None
                or now < row["finished_at"] + timedelta(seconds=policy.retry_interval_s)
            ):
                continue
            if policy.dependencies:
                successes = pg.execute(
                    """
                    SELECT DISTINCT dependency_key FROM duckbridge_meta.external_event
                    WHERE pipeline_key=%s AND correlation_key=%s AND succeeded
                    """,
                    [row["pipeline_key"], row["correlation_key"]],
                ).fetchall()
                if set(policy.dependencies) - {item["dependency_key"] for item in successes}:
                    continue
            return row
    return None


def work_once(
    pg: Connection, selected: str | None = None, *, now: datetime | None = None
) -> Outcome:
    selected = pipeline_key(selected) if selected is not None else None
    with execution_claim(pg):
        if unresolved := recover(pg):
            return unresolved
        prune_logs(pg)
        workspace = pg.execute("SELECT path FROM duckbridge_meta.workspace").fetchone()
        if workspace:
            cleanup_scratch(Path(workspace["path"]))
        if now is None:
            clock = pg.execute("SELECT clock_timestamp() AS utc").fetchone()
            assert clock is not None
            now = clock["utc"]
        enqueue_daily(pg, selected, now)
        queued = eligible_request(pg, selected, now)
        if not queued:
            return {"state": "IDLE"}
        pipeline = queued["pipeline_key"]
        revision, plan = load_revision(pg, pipeline, queued["revision_id"])
        result = execute_locked(
            pg,
            pipeline,
            queued["request_key"],
            revision,
            plan,
            queued_request=queued["request_id"],
            observer=lambda execution: observe(pg, execution),
        )
        log_event(
            pg,
            result,
            "attempt_finished",
            None,
            {
                "state": result["state"],
                "diagnostic": result["diagnostic"],
            },
        )
        return result
