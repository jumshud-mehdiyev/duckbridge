from __future__ import annotations

import json
import os
import subprocess
import sys
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event
from uuid import UUID, uuid4

import duckdb
import psycopg
import pytest
import yaml
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from duckbridge import orchestration
from duckbridge.config import ConfigError, load_config
from duckbridge.metadata import activate, connect, import_revision, migrate
from duckbridge.runner import run
from duckbridge.storage import BusyError, RunError


@pytest.fixture
def metadata_db(monkeypatch: pytest.MonkeyPatch) -> Iterator[str]:
    source = os.getenv("DUCKBRIDGE_SYNTHETIC_DSN")
    password = os.getenv("DUCKBRIDGE_ADMIN_PASSWORD")
    if not source or not password:
        pytest.skip("start the isolated Compose fixture with the synthetic admin password")
    fields = conninfo_to_dict(source)
    assert fields.get("host") == "127.0.0.1" and fields.get("dbname") == "duckbridge_synthetic"
    assert fields.get("user") == "duckbridge_reader" and not fields.keys() & {"hostaddr", "service"}
    admin_dsn = make_conninfo(source, user="postgres", password=password)
    database = f"duckbridge_meta_{uuid4().hex}"
    with psycopg.connect(admin_dsn, autocommit=True) as admin:
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(database)))
        metadata = make_conninfo(admin_dsn, dbname=database)
        monkeypatch.setenv("DUCKBRIDGE_METADATA_DSN", metadata)
        try:
            with connect() as pg:
                assert migrate(pg) == migrate(pg) == [1, 2, 3, 4]
            yield admin_dsn
        finally:
            admin.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(database)))


def receipt_count(example: Path) -> int:
    with duckdb.connect(str(example.parent / "state/analytics.duckdb"), read_only=True) as db:
        return db.execute("SELECT count(*) FROM ops.publication_receipts").fetchall()[0][0]


def import_active(example: Path) -> UUID:
    with connect() as pg:
        return activate(pg, "default", import_revision(pg, example, "default"))


def test_revisions_execution_and_idempotency(
    example: Path, metadata_db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    original = yaml.safe_load(example.read_text())
    original["sources"].append({"id": "second", "dsn_env": "SECOND_SYNTHETIC_SOURCE"})
    original["datasets"][0]["extract"]["connection"] = "second"
    example.write_text(yaml.safe_dump(original))
    monkeypatch.setenv("SECOND_SYNTHETIC_SOURCE", os.environ["DUCKBRIDGE_SYNTHETIC_DSN"])
    pipeline = example.parent / "pipeline.yaml"
    pipeline.write_text(
        yaml.safe_dump(
            {
                "order": list(load_config(example).order),
                "serving": [
                    {
                        "dataset": "gold_customer_sales",
                        "server_ref": "reviewed",
                        "schema_name": "gold_api",
                        "table_name": "customer_sales",
                    }
                ],
            }
        )
    )
    with connect() as pg:
        initial = import_revision(pg, example, "default", pipeline)
        assert import_revision(pg, example, "default", pipeline) == initial
        activate(pg, "default", initial)
        assert pg.execute(
            "SELECT secret_env FROM duckbridge_meta.source_connection ORDER BY source_key"
        ).fetchall() == [
            {"secret_env": "SECOND_SYNTHETIC_SOURCE"},
            {"secret_env": "DUCKBRIDGE_SYNTHETIC_DSN"},
        ]
        assert pg.execute(
            "SELECT count(*) AS n FROM duckbridge_meta.serving_mapping"
        ).fetchone() == {"n": 1}
        remote = example.parent / "sql/customer_sales.sql"
        remote.write_text(remote.read_text().replace("sum(net_amount)", "sum(net_amount) + 100"))
        newer = import_revision(pg, example, "default", pipeline)
        assert initial != newer
        # The runtime uses the frozen SQL instead of this now-missing checkout file.
        remote.unlink()
        first = orchestration.execute(pg, "default", "manual:one")
        assert first["state"] == "SUCCESS" and first["revision_id"] == initial
        target = example.parent / "state/analytics.duckdb"
        with duckdb.connect(str(target), read_only=True) as db:
            revenue = db.execute(
                "SELECT revenue FROM gold.customer_sales ORDER BY customer_id LIMIT 1"
            ).fetchone()
        activate(pg, "default", newer)
        assert orchestration.execute(pg, "default", "manual:one") == first
        second = orchestration.execute(pg, "default", "manual:two")
        assert second["state"] == "SUCCESS" and second["revision_id"] == newer
        audit = orchestration.history(pg, "default", 10)
        assert len(audit) == 2 and all(a["receipt"] for a in audit)
        assert all(s["state"] == "SUCCESS" for a in audit for s in a["steps"])
        assert receipt_count(example) == 2
        with duckdb.connect(str(target), read_only=True) as db:
            observed = db.execute(
                "SELECT revenue FROM gold.customer_sales ORDER BY customer_id LIMIT 1"
            ).fetchone()
            assert db.execute(
                "SELECT count(*) FROM information_schema.tables WHERE table_schema='gold'"
            ).fetchone() == (1,)
        assert revenue is not None and observed is not None
        assert observed[0] - revenue[0] == 100


def test_invalid_dependencies_and_step_order_never_import(example: Path, metadata_db: str) -> None:
    options = example.parent / "options.yaml"
    options.write_text(yaml.safe_dump({"order": list(reversed(load_config(example).order))}))
    with connect() as pg:
        with pytest.raises(ConfigError, match="order violates"):
            import_revision(pg, example, "default", options)
        doc = yaml.safe_load(example.read_text())
        doc["datasets"][-1]["depends_on"] = ["missing"]
        example.write_text(yaml.safe_dump(doc))
        with pytest.raises(ConfigError, match="missing dependency"):
            import_revision(pg, example, "default")
        assert pg.execute("SELECT count(*) AS n FROM duckbridge_meta.revision").fetchone() == {
            "n": 0
        }


def test_post_commit_disconnect_then_reconcile_after_newer_publication(
    example: Path,
    metadata_db: str,
) -> None:
    import_active(example)
    with connect() as pg:
        observed = orchestration.execute(pg, "default", "lost", after_publication=pg.close)
        assert observed["state"] == "UNCERTAIN"
    assert receipt_count(example) == 1
    with connect() as pg:
        lost = orchestration.lookup(pg, "default", "lost")
        assert lost is not None and lost["state"] == "RUNNING"
        second = orchestration.execute(pg, "default", "newer")
        assert second["state"] == "SUCCESS"
        assert orchestration.reconcile(pg, "default", "lost")["state"] == "SUCCESS"
        assert orchestration.reconcile(pg, "default", "lost")["run_id"] == lost["run_id"]
    assert receipt_count(example) == 2


def test_partial_finalization_recovers_without_publishing_again(
    example: Path,
    metadata_db: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import_active(example)
    with connect() as pg:
        with monkeypatch.context() as patch:

            def unavailable(*args: object, **kwargs: object) -> None:
                raise psycopg.OperationalError("synthetic finalization failure")

            patch.setattr(orchestration, "finish_steps", unavailable)
            partial = orchestration.execute(pg, "default", "partial")
            assert partial["state"] == "PARTIAL"
        recovered = orchestration.reconcile(pg, "default", "partial")
        assert recovered["state"] == "SUCCESS" and recovered["run_id"] == partial["run_id"]
    assert receipt_count(example) == 1


def test_concurrent_claims_and_disconnected_writer(example: Path, metadata_db: str) -> None:
    import_active(example)
    publishing = Event()
    release = Event()

    def active_worker() -> dict:
        with connect() as pg:

            def hold() -> None:
                pg.close()
                publishing.set()
                assert release.wait(10)

            return orchestration.execute(pg, "default", "first", after_publication=hold)

    with ThreadPoolExecutor(max_workers=1) as pool:
        pending = pool.submit(active_worker)
        try:
            assert publishing.wait(10)
            with connect() as pg:
                assert orchestration.execute(pg, "default", "first")["state"] == "RUNNING"
                with pytest.raises(BusyError):
                    orchestration.execute(pg, "default", "other")
                with pytest.raises(BusyError):
                    orchestration.reconcile(pg, "default", "first")
        finally:
            release.set()
        assert pending.result(10)["state"] == "UNCERTAIN"
    with connect() as pg:
        assert orchestration.reconcile(pg, "default", "first")["state"] == "SUCCESS"
        with orchestration.execution_claim(pg):
            with connect() as other:
                with pytest.raises(RunError, match="metadata_workspace_busy"):
                    orchestration.execute(other, "default", "other")


def test_killed_run_reconciles_as_failed_and_preserves_old_tables(
    example: Path, metadata_db: str
) -> None:
    old_run = run(load_config(example))
    import_active(example)
    script = """
import os
from duckbridge import orchestration
from duckbridge.metadata import connect
from duckbridge.runner import run_locked
def killed(db, plan, run_id):
    run_locked(db, plan, run_id, before_commit=lambda: os._exit(71))
orchestration.run_locked = killed
with connect() as pg:
    orchestration.execute(pg, 'default', 'interrupted')
"""
    child = subprocess.run(
        [sys.executable, "-c", script], timeout=20, capture_output=True, text=True
    )
    assert child.returncode == 71, child.stderr
    with connect() as pg:
        result = orchestration.reconcile(pg, "default", "interrupted")
        assert result["state"] == "FAILED" and result["diagnostic"] == "interrupted_run"
    assert receipt_count(example) == 1
    with duckdb.connect(str(example.parent / "state/analytics.duckdb"), read_only=True) as db:
        assert db.execute("SELECT DISTINCT run_id FROM ops.publications").fetchone() == (old_run,)


def test_metadata_unavailable_before_claim_does_not_publish(
    example: Path, metadata_db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    import_active(example)
    dsn = os.environ["DUCKBRIDGE_METADATA_DSN"]
    monkeypatch.setenv("DUCKBRIDGE_METADATA_DSN", make_conninfo(dsn, password="synthetic_canary"))
    result = subprocess.run(
        [sys.executable, "-m", "duckbridge.cli", "metadata", "run", "--request-key", "blocked"],
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert result.returncode == 3 and not result.stderr
    assert json.loads(result.stdout)["diagnostic"] == "metadata_database_error"
    assert not load_config(example).path.exists()


def test_missing_workspace_keeps_outcome_uncertain(
    example: Path,
    metadata_db: str,
) -> None:
    import_active(example)
    with connect() as pg:
        assert (
            orchestration.execute(pg, "default", "unreachable", after_publication=pg.close)["state"]
            == "UNCERTAIN"
        )
    workspace_file = load_config(example).path
    temporary_name = workspace_file.with_suffix(".saved")
    workspace_file.rename(temporary_name)
    try:
        with connect() as pg:
            assert orchestration.reconcile(pg, "default", "unreachable")["state"] == "UNCERTAIN"
        assert not workspace_file.exists()
    finally:
        temporary_name.rename(workspace_file)
    with connect() as pg:
        assert orchestration.reconcile(pg, "default", "unreachable")["state"] == "SUCCESS"


def test_apparent_duckdb_commit_failure_can_be_reconciled(
    example: Path,
    metadata_db: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import_active(example)
    real_run = orchestration.run_locked

    def lose_ack(*args, **kwargs) -> None:
        real_run(*args, **kwargs)
        raise duckdb.IOException("synthetic lost commit acknowledgment")

    with connect() as pg:
        monkeypatch.setattr(orchestration, "run_locked", lose_ack)
        outcome = orchestration.execute(pg, "default", "ambiguous")
        assert outcome["state"] == "UNCERTAIN"
        assert orchestration.reconcile(pg, "default", "ambiguous")["state"] == "SUCCESS"
    assert receipt_count(example) == 1


def test_version_one_workspace_receives_additive_receipt_migration(
    example: Path, metadata_db: str
) -> None:
    plan = load_config(example)
    plan.path.parent.mkdir()
    with duckdb.connect(str(plan.path)) as db:
        db.execute("CREATE SCHEMA ops; CREATE TABLE ops.catalog (version INTEGER PRIMARY KEY)")
        db.execute("INSERT INTO ops.catalog VALUES (1)")
    run(plan)
    with duckdb.connect(str(plan.path), read_only=True) as db:
        assert db.execute("SELECT version FROM ops.catalog").fetchone() == (5,)
    assert receipt_count(example) == 1


def test_metadata_executes_frozen_change_and_batch_strategies(
    example: Path, metadata_db: str
) -> None:
    settings = yaml.safe_load(example.read_text())
    orders = next(d for d in settings["datasets"] if d["id"] == "raw_orders")
    orders["extract"].update(
        load_type="INCREMENTAL",
        incremental={"watermark": "ordered_at", "keys": ["id"], "start_at": "2000-01-01T00:00:00Z"},
    )
    settings["datasets"].append(
        {
            "id": "orders_batched",
            "layer": "silver",
            "table": "orders_batched",
            "depends_on": ["raw_orders"],
            "sql": "sql/orders_batched.sql",
            "transform_strategy": "DATE_BATCH",
            "date_batch": {"relation": "raw_orders", "date_column": "ordered_at", "batch_days": 10},
            "columns": [{"source": "id", "target": "id", "type": "INTEGER"}],
        }
    )
    example.write_text(yaml.safe_dump(settings))
    sql_path = example.parent / "sql/orders_batched.sql"
    sql_path.write_text("SELECT id FROM raw_orders WHERE {{batch_filter}}")
    import_active(example)
    sql_path.unlink()
    with connect() as pg:
        result = orchestration.execute(pg, "default", "strategy")
        assert result["state"] == "SUCCESS"
    from duckbridge.worker import enqueue, work_once

    with connect() as pg:
        enqueue(pg, "default", "batch-progress")
        scheduled = work_once(pg)
        progress = pg.execute(
            """
            SELECT fields FROM duckbridge_meta.execution_event
            WHERE run_id=%s AND dataset_key='orders_batched' AND event_kind='batch_prepared'
            """,
            [scheduled["run_id"]],
        ).fetchall()
        assert progress and progress[0]["fields"]["row_count"] > 0
        assert "duration_ms" in progress[0]["fields"]
    with duckdb.connect(str(example.parent / "state/analytics.duckdb"), read_only=True) as db:
        assert db.execute("SELECT count(*) FROM silver.orders_batched").fetchone()[0] > 0
        assert db.execute("SELECT count(*) FROM ops.checkpoints").fetchone() == (1,)
        assert db.execute("SELECT sum(inserted_rows) FROM ops.date_batches").fetchone()[0] > 0


def schedule_pipeline(example: Path, **policy: object) -> None:
    options = example.parent / "scheduler.yaml"
    options.write_text(yaml.safe_dump({"schedule": policy}))
    with connect() as pg:
        activate(pg, "default", import_revision(pg, example, "default", options))


def test_worker_dependency_events_and_duplicate_polls(example: Path, metadata_db: str) -> None:
    from duckbridge.worker import enqueue, submit_event, work_once

    schedule_pipeline(example, dependencies=["airflow", "quality"])
    with connect() as pg:
        first = enqueue(pg, "default", "request-1", "upstream-run-1")
        assert enqueue(pg, "default", "request-1", "upstream-run-1") == first
        with pytest.raises(RunError, match="metadata_request_key_conflict"):
            enqueue(pg, "default", "request-1", "other")
        assert work_once(pg)["state"] == "IDLE"
        submit_event(pg, "default", "airflow", "failed-attempt", "upstream-run-1", False)
        submit_event(pg, "default", "quality", "another-run", "upstream-run-2", True)
        assert work_once(pg)["state"] == "IDLE"
        submit_event(pg, "default", "quality", "quality-1", "upstream-run-1", True)
        assert work_once(pg)["state"] == "IDLE"
        for _ in range(2):
            submit_event(pg, "default", "airflow", "success-1", "upstream-run-1", True)
        with pytest.raises(RunError, match="metadata_event_id_conflict"):
            submit_event(pg, "default", "airflow", "success-1", "upstream-run-1", False)
        assert work_once(pg, "default")["state"] == "SUCCESS"
        assert work_once(pg)["state"] == "IDLE"
        history = orchestration.history(pg, "default", 10)
        assert len(history) == 1
        assert history[0]["completed_steps"] == 6 and history[0]["current_step"] is None
        assert all(step["row_count"] is not None for step in history[0]["steps"])
        assert pg.execute("""
            SELECT count(*) AS n FROM duckbridge_meta.execution_event
            WHERE event_kind='step_prepared'
            """).fetchone() == {"n": 6}
    assert receipt_count(example) == 1


def test_daily_window_is_half_open_and_idempotent(example: Path, metadata_db: str) -> None:
    from datetime import UTC, datetime

    from duckbridge.worker import work_once

    schedule_pipeline(
        example,
        timezone="America/New_York",
        window_start="23:00",
        window_end="01:00",
        enqueue_daily=True,
    )
    with connect() as pg:

        def poll(at: str) -> str:
            return work_once(pg, now=datetime.fromisoformat(at).astimezone(UTC))["state"]

        assert poll("2025-01-02T03:59:00+00:00") == "IDLE"
        assert poll("2025-01-02T04:00:00+00:00") == "SUCCESS"
        assert poll("2025-01-02T05:30:00+00:00") == "IDLE"
        assert poll("2025-01-02T06:00:00+00:00") == "IDLE"
        assert orchestration.history(pg, "default", 10)[0]["request_key"] == "schedule:2025-01-01"
    assert receipt_count(example) == 1


def test_worker_retries_only_confirmed_failures_and_exhausts_limit(
    example: Path,
    metadata_db: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from datetime import timedelta

    from duckbridge.worker import enqueue, work_once

    schedule_pipeline(
        example, max_attempts=2, retry_interval_s=60, retry_on=["source_database_error"]
    )
    dsn = os.environ["DUCKBRIDGE_SYNTHETIC_DSN"]
    monkeypatch.setenv("DUCKBRIDGE_SYNTHETIC_DSN", make_conninfo(dsn, password="synthetic_canary"))
    with connect() as pg:
        enqueue(pg, "default", "retry")
        first = work_once(pg)
        assert first["state"] == "FAILED" and first["attempt_no"] == 1
        assert first["diagnostic"] == "source_database_error"
        assert work_once(pg, now=first["finished_at"] + timedelta(seconds=59))["state"] == "IDLE"
        second = work_once(pg, now=first["finished_at"] + timedelta(seconds=60))
        assert second["state"] == "FAILED" and second["attempt_no"] == 2
        monkeypatch.setenv("DUCKBRIDGE_SYNTHETIC_DSN", dsn)
        assert work_once(pg, now=second["finished_at"] + timedelta(minutes=2))["state"] == "IDLE"
        assert len(orchestration.history(pg, "default", 10)) == 2
    assert receipt_count(example) == 0


def test_worker_retention_and_recovers_post_commit_without_rerun(
    example: Path,
    metadata_db: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from duckbridge.worker import enqueue, work_once

    schedule_pipeline(example, log_retention_days=1)
    with connect() as pg:
        enqueue(pg, "default", "committed")
        with monkeypatch.context() as patch:

            def unavailable(*args: object, **kwargs: object) -> None:
                raise psycopg.OperationalError("synthetic finalization failure")

            patch.setattr(orchestration, "finish_steps", unavailable)
            partial = work_once(pg)
            assert partial["state"] == "PARTIAL"
            pg.execute(
                "UPDATE duckbridge_meta.execution_event SET observed_at=now()-interval '2 days'"
            )
        assert work_once(pg)["state"] == "IDLE"
        recovered = orchestration.lookup(pg, "default", "committed")
        assert (
            recovered
            and recovered["state"] == "SUCCESS"
            and recovered["run_id"] == partial["run_id"]
        )
        assert pg.execute("""
            SELECT event_kind FROM duckbridge_meta.execution_event ORDER BY event_id
            """).fetchall() == [{"event_kind": "reconciled"}]
    assert receipt_count(example) == 1


def test_concurrent_workers_expose_prepared_steps_before_commit(
    example: Path,
    metadata_db: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from duckbridge.worker import enqueue, work_once

    import_active(example)
    started, release = Event(), Event()
    real_run = orchestration.run_locked

    def hold() -> None:
        started.set()
        assert release.wait(10)

    def blocked(db, plan, run_id, **kwargs):
        return real_run(db, plan, run_id, before_commit=hold, **kwargs)

    monkeypatch.setattr(orchestration, "run_locked", blocked)
    with connect() as pg:
        enqueue(pg, "default", "concurrent")

    def claim() -> dict:
        with connect() as pg:
            return work_once(pg)

    with ThreadPoolExecutor(max_workers=1) as pool:
        pending = pool.submit(claim)
        try:
            assert started.wait(10)
            with connect() as pg:
                row = orchestration.history(pg, "default", 1)[0]
                assert row["state"] == "RUNNING"
                assert row["completed_steps"] == 6
                assert row["current_step"] == "gold_customer_sales"
                assert row["receipt"] is None
                with pytest.raises(RunError, match="metadata_workspace_busy"):
                    work_once(pg)
        finally:
            release.set()
        assert pending.result(10)["state"] == "SUCCESS"
    assert receipt_count(example) == 1


def test_worker_recovers_killed_attempt_before_retry(example: Path, metadata_db: str) -> None:
    from datetime import UTC, datetime, timedelta

    from duckbridge.worker import enqueue, work_once

    schedule_pipeline(example, max_attempts=2, retry_interval_s=1, retry_on=["interrupted_run"])
    with connect() as pg:
        enqueue(pg, "default", "stale")
    script = """
import os
from duckbridge import orchestration
from duckbridge.metadata import connect
from duckbridge.runner import run_locked
from duckbridge.worker import work_once
def killed(db, plan, run_id, **kwargs):
    run_locked(db, plan, run_id, before_commit=lambda: os._exit(74), **kwargs)
orchestration.run_locked = killed
with connect() as pg:
    work_once(pg)
"""
    child = subprocess.run(
        [sys.executable, "-c", script], timeout=20, capture_output=True, text=True
    )
    assert child.returncode == 74, child.stderr
    with connect() as pg:
        result = work_once(pg, now=datetime.now(UTC) + timedelta(seconds=5))
        assert result["state"] == "SUCCESS" and result["attempt_no"] == 2
        assert [row["state"] for row in orchestration.history(pg, "default", 10)] == [
            "SUCCESS",
            "FAILED",
        ]
    assert receipt_count(example) == 1


def test_worker_blocks_queue_until_disconnected_commit_is_reconciled(
    example: Path,
    metadata_db: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from duckbridge import worker

    import_active(example)
    real_execute = worker.execute_locked

    def disconnect(pg, *args, **kwargs):
        return real_execute(pg, *args, **kwargs, after_publication=pg.close)

    with connect() as pg:
        worker.enqueue(pg, "default", "committed")
        with monkeypatch.context() as patch:
            patch.setattr(worker, "execute_locked", disconnect)
            result = worker.work_once(pg)
            assert result["state"] == "UNCERTAIN"
    path = load_config(example).path
    saved = path.with_suffix(".unavailable")
    path.rename(saved)
    try:
        with connect() as pg:
            worker.enqueue(pg, "default", "waiting")
            blocked = worker.work_once(pg)
            assert blocked["run_id"] == result["run_id"] and blocked["state"] == "UNCERTAIN"
            assert orchestration.lookup(pg, "default", "waiting") is None
    finally:
        saved.rename(path)
    with connect() as pg:
        assert worker.work_once(pg)["state"] == "SUCCESS"
        assert [row["state"] for row in orchestration.history(pg, "default", 10)] == [
            "SUCCESS",
            "SUCCESS",
        ]
    assert receipt_count(example) == 2


def test_worker_metadata_outage_leaves_queued_request_unclaimed(
    example: Path,
    metadata_db: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from duckbridge.worker import enqueue, work_once

    import_active(example)
    with connect() as pg:
        enqueue(pg, "default", "waiting-for-store")
    with monkeypatch.context() as patch:
        dsn = os.environ["DUCKBRIDGE_METADATA_DSN"]
        patch.setenv("DUCKBRIDGE_METADATA_DSN", make_conninfo(dsn, password="synthetic_canary"))
        result = subprocess.run(
            [sys.executable, "-m", "duckbridge.cli", "metadata", "worker"],
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
        assert result.returncode == 3 and not result.stderr
        assert json.loads(result.stdout)["diagnostic"] == "metadata_database_error"
    assert not load_config(example).path.exists()
    with connect() as pg:
        assert work_once(pg)["state"] == "SUCCESS"


def test_failed_migration_does_not_publish_ddl_or_ledger(
    metadata_db: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from shutil import copytree

    from duckbridge import metadata

    root = tmp_path / "migrations-fixture"
    copytree(metadata.files("duckbridge").joinpath("migrations"), root / "migrations")
    (root / "migrations/005_failed.sql").write_text(
        "CREATE TABLE duckbridge_meta.interrupted(i int); SELECT 1/0;"
    )
    with connect() as pg:
        with monkeypatch.context() as patch:
            patch.setattr(metadata, "files", lambda _: root)
            with pytest.raises(psycopg.errors.DivisionByZero):
                migrate(pg)
        assert pg.execute(
            "SELECT to_regclass('duckbridge_meta.interrupted') AS name"
        ).fetchone() == {"name": None}
        assert migrate(pg) == [1, 2, 3, 4]


def test_manual_request_cannot_reserve_daily_key(example: Path, metadata_db: str) -> None:
    import_active(example)
    with connect() as pg:
        with pytest.raises(ConfigError, match="reserved"):
            orchestration.execute(pg, "default", "schedule:2026-01-10")


def test_start_failure_can_reconcile_without_native_publication(
    example: Path, metadata_db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    import_active(example)

    def interrupted(*args: object, **kwargs: object) -> None:
        raise OSError("synthetic handoff interruption")

    with connect() as pg, monkeypatch.context() as patch:
        patch.setattr(orchestration, "run_locked", interrupted)
        outcome = orchestration.execute(pg, "default", "handoff")
        assert outcome["state"] == "UNCERTAIN"
        recovered = orchestration.reconcile(pg, "default", "handoff")
        assert recovered["state"] == "FAILED"
        assert recovered["diagnostic"] == "interrupted_run"
    assert receipt_count(example) == 0


def test_kill_after_metadata_start_releases_queue(example: Path, metadata_db: str) -> None:
    from duckbridge.worker import enqueue, work_once

    import_active(example)
    script = """
import os, signal
from duckbridge import orchestration
from duckbridge.metadata import connect
real_start = orchestration.start
def kill_after_start(*args, **kwargs):
    real_start(*args, **kwargs)
    os.kill(os.getpid(), signal.SIGKILL)
orchestration.start = kill_after_start
with connect() as pg:
    orchestration.execute(pg, 'default', 'killed')
"""
    child = subprocess.run([sys.executable, "-c", script], timeout=20, check=False)
    assert child.returncode == -9
    with connect() as pg:
        enqueue(pg, "default", "next")
        assert work_once(pg)["state"] == "SUCCESS"
        assert orchestration.lookup(pg, "default", "killed")["diagnostic"] == "interrupted_run"
    assert receipt_count(example) == 1


def test_guarded_operator_resolution_of_legacy_gap(example: Path, metadata_db: str) -> None:
    from duckbridge.worker import enqueue, work_once

    revision = import_active(example)
    with connect() as pg:
        published = orchestration.execute(pg, "default", "published")
        with duckdb.connect(str(load_config(example).path), read_only=True) as db:
            workspace_id = orchestration.identity(db)
        legacy = uuid4()
        orchestration.start(pg, "default", "legacy", revision, workspace_id, run_id=legacy)
        assert (
            orchestration.reconcile(pg, "default", "legacy")["diagnostic"]
            == "local_attempt_missing"
        )
        with pytest.raises(RunError, match="matching_uncertain_run"):
            orchestration.reconcile(pg, "default", "legacy", abandon_missing_attempt=uuid4())
        with pytest.raises(RunError, match="matching_uncertain_run"):
            orchestration.reconcile(
                pg, "default", "published", abandon_missing_attempt=published["run_id"]
            )
        settled = orchestration.reconcile(pg, "default", "legacy", abandon_missing_attempt=legacy)
        assert settled["state"] == "FAILED"
        assert settled["diagnostic"] == "operator_abandoned_missing_attempt"
        enqueue(pg, "default", "next")
        assert work_once(pg)["state"] == "SUCCESS"
    assert receipt_count(example) == 2


def test_legacy_daily_collision_leaves_other_work_eligible(example: Path, metadata_db: str) -> None:
    from datetime import UTC, datetime

    from duckbridge.worker import enqueue, work_once

    schedule_pipeline(example, enqueue_daily=True, window_start="00:00", window_end="23:59")
    when = datetime(2026, 1, 10, 12, tzinfo=UTC)
    with connect() as pg:
        revision, _ = orchestration.load_revision(pg, "default")
        pg.execute(
            """
            INSERT INTO duckbridge_meta.execution_request
            (request_id,pipeline_key,request_key,revision_id)
            VALUES (%s,'default','schedule:2026-01-10',%s)
        """,
            [uuid4(), revision],
        )
        enqueue(pg, "default", "other")
        assert work_once(pg, now=when)["request_key"] == "other"
        assert work_once(pg, now=when)["state"] == "IDLE"
