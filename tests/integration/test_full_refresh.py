import json
import os
import selectors
import subprocess
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from decimal import Decimal
from pathlib import Path

import duckdb
import psycopg
import pytest
import yaml
from psycopg.conninfo import conninfo_to_dict

from duckbridge.config import load_config
from duckbridge.runner import run
from duckbridge.storage import RunError, history

COUNTS = {
    "raw.customers": 12,
    "raw.products": 8,
    "raw.orders": 36,
    "raw.order_items": 108,
    "silver.order_items": 108,
    "gold.customer_sales": 12,
}


@pytest.fixture(autouse=True)
def synthetic_postgres() -> str:
    dsn = os.getenv("DUCKBRIDGE_SYNTHETIC_DSN")
    if not dsn:
        pytest.skip(
            "start the isolated PostgreSQL Compose fixture before running integration tests"
        )
    values = conninfo_to_dict(dsn)
    if (
        values.get("host") != "127.0.0.1"
        or "hostaddr" in values
        or "service" in values
        or values.get("dbname") != "duckbridge_synthetic"
        or values.get("user") != "duckbridge_reader"
    ):
        pytest.fail("integration tests require the loopback Compose fixture")
    return dsn


def cli(example: Path, *args: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, "-m", "duckbridge.cli", "--config", str(example), *args],
        capture_output=True,
        text=True,
        timeout=20,
        check=False,
    )


def snapshot(example: Path) -> tuple[dict, list]:
    with duckdb.connect(str(load_config(example).path), read_only=True) as db:
        tables = {
            table: db.execute(f"SELECT * FROM {table} ORDER BY ALL").fetchall() for table in COUNTS
        }
        markers = db.execute("SELECT * FROM ops.publications ORDER BY ALL").fetchall()
        return tables, markers


def test_full_refresh_and_identical_rerun(example: Path, synthetic_postgres: str) -> None:
    assert cli(example, "init").returncode == 0
    first = cli(example, "run")
    assert first.returncode == 0, first.stdout
    before, markers = snapshot(example)
    assert {table: len(rows) for table, rows in before.items()} == COUNTS
    assert {marker[-1] for marker in markers} == {json.loads(first.stdout)["run_id"]}
    second = cli(example, "run")
    assert second.returncode == 0, second.stdout
    after, markers = snapshot(example)
    assert after == before
    assert {marker[-1] for marker in markers} == {json.loads(second.stdout)["run_id"]}
    assert all(isinstance(row[-1], Decimal) for row in after["gold.customer_sales"])
    with duckdb.connect(str(load_config(example).path), read_only=True) as db:
        assert db.execute("DESCRIBE gold.customer_sales").fetchall() == [
            ("customer_id", "INTEGER", "NO", None, None, None),
            ("customer_name", "VARCHAR", "NO", None, None, None),
            ("order_count", "BIGINT", "NO", None, None, None),
            ("line_count", "BIGINT", "NO", None, None, None),
            ("revenue", "DECIMAL(18,2)", "NO", None, None, None),
        ]
    with psycopg.connect(synthetic_postgres) as conn:
        assert conn.info.server_version // 10000 == 15
        source = conn.execute("""
            SELECT sum(items.quantity * products.price)
            FROM synthetic.order_items AS items JOIN synthetic.products AS products
                ON items.product_id = products.id
            """).fetchone()
        assert source is not None
        assert sum(row[-1] for row in after["gold.customer_sales"]) == source[0]
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute("UPDATE synthetic.customers SET name = 'denied'")
    runs = json.loads(cli(example, "history", "--limit", "1").stdout)["runs"]
    assert runs[0]["status"] == "succeeded"
    assert runs[0]["duration_ms"] > 0
    for stats in runs[0]["datasets"]:
        assert stats["row_count"] == COUNTS[f"{stats['layer']}.{stats['target_table']}"]
        if stats["layer"] == "raw":
            assert stats["source_count"] == stats["streamed_count"] == stats["row_count"]


def test_quality_failure_keeps_all_publications(example: Path) -> None:
    plan = load_config(example)
    previous_run = run(plan)
    before = snapshot(example)
    example.write_text(example.read_text().replace("minimum: 1", "minimum: 109"))
    plan = load_config(example)
    with pytest.raises(RunError, match="blocking_quality_failure"):
        run(plan)
    assert snapshot(example) == before
    failed, success = history(plan, 2)
    assert success["run_id"] == previous_run and success["status"] == "succeeded"
    assert failed["status"] == "failed" and failed["dataset_id"] == "silver_order_items"
    assert any(
        rule["rule_id"] == "nonempty_lines" and rule["observed"] == 108 and rule["passed"] is False
        for rule in failed["rules"]
    )


def test_precommit_failure_rolls_back_changed_data_and_success_marker(example: Path) -> None:
    run(load_config(example))
    before = snapshot(example)
    sql = example.parent / "sql" / "customer_sales.sql"
    sql.write_text(sql.read_text().replace("sum(net_amount)", "sum(net_amount) + 100"))
    plan = load_config(example)

    def fail() -> None:
        raise RuntimeError("private-canary")

    with pytest.raises(RunError, match="pre_commit_failed"):
        run(plan, before_commit=fail)
    assert snapshot(example) == before
    assert [r["status"] for r in history(plan, 2)] == ["failed", "succeeded"]
    assert "private-canary" not in str(history(plan, 2))
    run(plan)
    assert snapshot(example)[0]["gold.customer_sales"] != before[0]["gold.customer_sales"]


def test_refresh_promotion_preserves_view_and_staging_is_transactional(example: Path) -> None:
    plan = load_config(example)
    first = run(plan)
    with duckdb.connect(str(plan.path)) as db:
        db.execute("CREATE VIEW gold.sales_view AS SELECT * FROM gold.customer_sales")
        expected = db.execute("FROM gold.sales_view ORDER BY ALL").fetchall()

    def interrupt() -> None:
        raise RuntimeError("interrupted publication")

    with pytest.raises(RunError, match="pre_commit_failed"):
        run(plan, before_commit=interrupt)
    with duckdb.connect(str(plan.path), read_only=True) as db:
        assert db.execute("FROM gold.sales_view ORDER BY ALL").fetchall() == expected
        assert db.execute("SELECT run_id FROM ops.publication_receipts").fetchall() == [(first,)]
        assert not any(
            name.startswith("_duckbridge_stage_")
            for (name,) in db.execute("SELECT table_name FROM duckdb_tables()").fetchall()
        )

    second = run(plan)
    with duckdb.connect(str(plan.path), read_only=True) as db:
        assert db.execute("FROM gold.sales_view ORDER BY ALL").fetchall() == expected
        assert {
            row[0] for row in db.execute("SELECT run_id FROM ops.publication_receipts").fetchall()
        } == {first, second}
        assert not any(
            name.startswith("_duckbridge_stage_")
            for (name,) in db.execute("SELECT table_name FROM duckdb_tables()").fetchall()
        )


@contextmanager
def process_holding(script: str, config: Path) -> Iterator[subprocess.Popen]:
    with subprocess.Popen(
        [sys.executable, "-c", script, str(config)],
        text=True,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    ) as child:
        assert child.stdout is not None
        with selectors.DefaultSelector() as selector:
            selector.register(child.stdout, selectors.EVENT_READ)
            if not selector.select(timeout=15):
                child.kill()
                raise AssertionError("child did not reach the hold point")
            signal = child.stdout.readline().strip()
        if signal != "ready":
            child.kill()
            _, error = child.communicate(timeout=5)
            raise AssertionError(f"child failed before hold point: {error}")
        try:
            yield child
        finally:
            if child.poll() is None:
                child.kill()
                child.communicate(timeout=5)


WRITER = """
import sys
from pathlib import Path
from duckbridge.config import load_config
from duckbridge.runner import run

def hold():
    print("ready", flush=True)
    assert sys.stdin.readline().strip() == "release"

run(load_config(Path(sys.argv[1])), before_commit=hold)
"""

READER = """
import sys
from pathlib import Path
import duckdb
from duckbridge.config import load_config

with duckdb.connect(str(load_config(Path(sys.argv[1])).path), read_only=True) as db:
    db.begin()
    assert db.execute("SELECT count(*) FROM gold.customer_sales").fetchone() == (12,)
    print("ready", flush=True)
    assert sys.stdin.readline().strip() == "release"
    assert db.execute("SELECT count(*) FROM gold.customer_sales").fetchone() == (12,)
    db.commit()
    print("still connected", flush=True)
"""


def test_concurrent_writer_rejected(example: Path) -> None:
    with process_holding(WRITER, example) as first:
        result = cli(example, "run")
        assert result.returncode == 4
        assert json.loads(result.stdout)["category"] == "workspace_writer"
        stdout, stderr = first.communicate("release\n", timeout=10)
        assert first.returncode == 0, (stdout, stderr)
    assert [r["status"] for r in history(load_config(example), 10)] == ["succeeded"]


def test_active_reader_survives_busy_then_writer_succeeds(example: Path) -> None:
    plan = load_config(example)
    before = run(plan)
    with process_holding(READER, example) as reader:
        busy = cli(example, "run")
        assert busy.returncode == 4, busy.stdout
        report = json.loads(busy.stdout)
        assert report["category"] == "native_file"
        assert report["retries"] > 0
        assert plan.workspace.busy_timeout_ms <= report["elapsed_ms"] < 2000
        assert reader.poll() is None
        stdout, stderr = reader.communicate("release\n", timeout=10)
        assert reader.returncode == 0, stderr
        assert "still connected" in stdout
    assert [r["run_id"] for r in history(plan, 10)] == [before]
    after = run(plan)
    assert {row[-1] for row in snapshot(example)[1]} == {after}


def test_process_death_reclaims_staging_and_marks_abandoned(example: Path) -> None:
    plan = load_config(example)
    run(plan)
    previous = snapshot(example)
    with process_holding(WRITER, example) as child:
        child.kill()
        child.communicate(timeout=5)
    # The first writable reopen may need to recover the WAL after the killed process.
    assert cli(example, "init").returncode == 0
    assert snapshot(example) == previous
    run(plan)
    assert snapshot(example)[0] == previous[0]
    assert [r["status"] for r in history(plan, 10)] == ["succeeded", "abandoned", "succeeded"]


def test_warning_rule_is_retained_without_blocking_publication(example: Path) -> None:
    example.write_text(
        example.read_text().replace(
            "kind: row_count, minimum: 1", "kind: row_count, minimum: 109, blocking: false"
        )
    )
    plan = load_config(example)
    run(plan)
    result = history(plan, 1)[0]
    assert result["status"] == "succeeded"
    assert next(rule for rule in result["rules"] if rule["rule_id"] == "nonempty_lines") == {
        "dataset_id": "silver_order_items",
        "rule_id": "nonempty_lines",
        "passed": False,
        "blocking": False,
        "observed": 108,
    }


def test_source_error_diagnostics_do_not_expose_connection_values(
    example: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    plan = load_config(example)
    run(plan)
    previous = snapshot(example)
    dsn = os.environ["DUCKBRIDGE_SYNTHETIC_DSN"]
    parameters = conninfo_to_dict(dsn)
    parameters["password"] = "invalid-private-canary"
    monkeypatch.setenv("DUCKBRIDGE_SYNTHETIC_DSN", psycopg.conninfo.make_conninfo(**parameters))
    failed = cli(example, "run")
    assert failed.returncode == 3
    assert json.loads(failed.stdout)["diagnostic"] == "source_database_error"
    assert not failed.stderr and "invalid-private-canary" not in failed.stdout
    assert snapshot(example) == previous
    assert "invalid-private-canary" not in str(history(plan, 2))


@pytest.mark.parametrize("filename", ["ops.duckdb", "raw.duckdb"])
def test_workspace_filename_can_match_a_schema(example: Path, filename: str) -> None:
    example.write_text(example.read_text().replace("analytics.duckdb", filename))
    plan = load_config(example)
    run_id = run(plan)
    assert history(plan, 1)[0]["run_id"] == run_id
    with duckdb.connect(str(plan.path), read_only=True) as db:
        catalog = Path(filename).stem
        assert db.execute(f'SELECT count(*) FROM "{catalog}".raw.customers').fetchone() == (12,)


@pytest.fixture
def local_native_extension() -> dict:
    path = os.getenv("DUCKBRIDGE_TEST_POSTGRES_EXTENSION")
    if not path:
        pytest.skip("set DUCKBRIDGE_TEST_POSTGRES_EXTENSION to test the native opt-in")
    from hashlib import file_digest

    with Path(path).open("rb") as binary:
        digest = file_digest(binary, "sha256").hexdigest()
    return {"path": path, "sha256": digest, "allow_unsigned_local_build": True}


def native_example(
    example: Path, extension: dict, engine: str, *, source_settings: dict | None = None
) -> dict:
    import yaml

    config = yaml.safe_load(example.read_text())
    config["postgres_extension"] = extension
    config["sources"][0].update(source_settings or {})
    customers = config["datasets"][0]["extract"]
    customers.update(
        engine=engine, count_mode="EXACT", strategy="STANDARD", load_type="FULL_REFRESH"
    )
    customers.pop("exact_count", None)
    if engine == "postgres_query":
        customers["remote_sql"] = "sql/customers_remote.sql"
        (example.parent / customers["remote_sql"]).write_text(
            "SELECT id, name FROM synthetic.customers WHERE id > 0"
        )
    example.write_text(yaml.safe_dump(config))
    return config


@pytest.mark.parametrize("engine", ["attach", "postgres_query"])
def test_native_matches_psycopg_and_preserves_previous_publication(
    example: Path, local_native_extension: dict, engine: str
) -> None:
    run(load_config(example))
    baseline, _ = snapshot(example)
    config = native_example(example, local_native_extension, engine)
    config["datasets"][1]["extract"]["engine"] = "attach"
    import yaml

    example.write_text(yaml.safe_dump(config))
    plan = load_config(example)
    native_run = run(plan)
    assert snapshot(example)[0] == baseline
    latest = history(plan, 1)[0]
    assert latest["run_id"] == native_run
    assert all(
        row["source_count"] == row["row_count"]
        for row in latest["datasets"]
        if row["layer"] == "raw"
    )
    before = snapshot(example)

    def before_commit() -> None:
        raise RuntimeError("injected before commit")

    with pytest.raises(RunError, match="pre_commit_failed"):
        run(plan, before_commit=before_commit)
    assert snapshot(example) == before

    config["datasets"][0]["extract"]["count_mode"] = "NONE"
    example.write_text(yaml.safe_dump(config))
    plan = load_config(example)
    run(plan)
    assert snapshot(example)[0] == baseline
    stats = next(d for d in history(plan, 1)[0]["datasets"] if d["dataset_id"] == "raw_customers")
    assert stats["source_count"] is None


def test_native_rejects_artifact_digest_and_unsigned_default(
    example: Path, local_native_extension: dict
) -> None:
    native_example(example, {**local_native_extension, "sha256": "0" * 64}, "attach")
    with pytest.raises(RunError, match="postgres_extension_digest_mismatch"):
        run(load_config(example))
    native_example(
        example, {**local_native_extension, "allow_unsigned_local_build": False}, "attach"
    )
    with pytest.raises(RunError, match="postgres_extension_load_failed"):
        run(load_config(example))


def test_transform_cannot_read_native_attachment_or_external_files(
    example: Path, local_native_extension: dict
) -> None:
    native_example(example, local_native_extension, "attach")
    plan = load_config(example)
    # Pass a trusted internally constructed Plan directly to exercise the execution
    # boundary independently of the SQL parser's declared-relation checks.
    plan.queries["silver_order_items", ""] = (
        "SELECT * FROM read_csv_auto('/proc/self/environ') CROSS JOIN raw_order_items"
    )
    with pytest.raises(RunError, match="transformation_failed"):
        run(plan)


@pytest.mark.parametrize(
    ("settings", "error"),
    [
        ({"statement_timeout_s": 1, "extraction_timeout_s": 15}, "source_statement_timeout"),
        (
            {"statement_timeout_s": 15, "connect_timeout_s": 2, "extraction_timeout_s": 2},
            "source_elapsed_timeout",
        ),
    ],
)
def test_native_timeout_releases_backend_and_keeps_publication(
    example: Path,
    local_native_extension: dict,
    synthetic_postgres: str,
    monkeypatch: pytest.MonkeyPatch,
    settings: dict,
    error: str,
) -> None:
    import time

    run(load_config(example))
    before = snapshot(example)
    monkeypatch.setenv(
        "DUCKBRIDGE_SYNTHETIC_DSN",
        psycopg.conninfo.make_conninfo(
            synthetic_postgres, application_name="duckbridge_timeout_probe"
        ),
    )
    native_example(example, local_native_extension, "postgres_query", source_settings=settings)
    (example.parent / "sql/customers_remote.sql").write_text(
        "SELECT id, name FROM synthetic.customers CROSS JOIN pg_sleep(12)"
    )
    with pytest.raises(RunError, match=error):
        run(load_config(example))
    assert snapshot(example) == before
    with psycopg.connect(synthetic_postgres, autocommit=True) as conn:
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            if conn.execute("""
                SELECT count(*) FROM pg_stat_activity WHERE application_name = 'duckbridge_timeout_probe'
                """).fetchone() == (0,):
                break
            time.sleep(0.05)
        else:
            pytest.fail("native timeout left a PostgreSQL connection active")
    (example.parent / "sql/customers_remote.sql").write_text(
        "SELECT id, name FROM synthetic.does_not_exist"
    )
    with pytest.raises(RunError, match="native_source_error"):
        run(load_config(example))
    assert snapshot(example) == before


def await_backend(dsn: str, application: str, *, wait_event: str | None = None) -> None:
    import time

    deadline = time.monotonic() + 8
    with psycopg.connect(dsn, autocommit=True) as connection:
        while time.monotonic() < deadline:
            observed = connection.execute(
                """
                SELECT wait_event FROM pg_stat_activity
                WHERE application_name = %s AND state = 'active'
                """,
                [application],
            ).fetchall()
            if observed and (wait_event is None or (wait_event,) in observed):
                return
            time.sleep(0.05)
    pytest.fail("native test backend did not reach the expected state")


@pytest.mark.parametrize("signal_name", ["SIGINT", "SIGKILL"])
def test_interrupted_native_run_releases_source_and_preserves_publication(
    example: Path,
    local_native_extension: dict,
    synthetic_postgres: str,
    monkeypatch: pytest.MonkeyPatch,
    signal_name: str,
) -> None:
    import signal

    run(load_config(example))
    previous = snapshot(example)
    tag = "duckbridge_cancel_probe"
    monkeypatch.setenv(
        "DUCKBRIDGE_SYNTHETIC_DSN",
        psycopg.conninfo.make_conninfo(synthetic_postgres, application_name=tag),
    )
    native_example(example, local_native_extension, "postgres_query")
    (example.parent / "sql/customers_remote.sql").write_text(
        "SELECT id, name FROM synthetic.customers CROSS JOIN pg_sleep(15)"
    )
    with subprocess.Popen(
        [sys.executable, "-m", "duckbridge.cli", "--config", str(example), "run"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    ) as child:
        try:
            await_backend(synthetic_postgres, tag, wait_event="PgSleep")
            termination = signal.Signals[signal_name]
            child.send_signal(termination)
            stdout, stderr = child.communicate(timeout=10)
            if signal_name == "SIGINT":
                assert child.returncode == 130, (stdout, stderr)
                assert json.loads(stdout)["diagnostic"] == "run_cancelled"
            else:
                assert child.returncode == -termination, (stdout, stderr)
                assert cli(example, "init").returncode == 0
                assert history(load_config(example), 1)[0]["status"] == "abandoned"
        finally:
            if child.poll() is None:
                child.kill()
                child.communicate(timeout=5)
    assert snapshot(example) == previous
    with psycopg.connect(synthetic_postgres, autocommit=True) as connection:
        import time

        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            if connection.execute(
                "SELECT count(*) FROM pg_stat_activity WHERE application_name = %s", [tag]
            ).fetchone() == (0,):
                break
            time.sleep(0.05)
        else:
            pytest.fail("interrupt left a native PostgreSQL connection active")


def test_native_exact_count_shares_snapshot_with_scan(
    example: Path,
    local_native_extension: dict,
    synthetic_postgres: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import yaml

    password = os.getenv("DUCKBRIDGE_ADMIN_PASSWORD")
    if not password:
        pytest.skip("the exact snapshot probe requires the isolated Compose owner")
    admin_dsn = psycopg.conninfo.make_conninfo(
        synthetic_postgres, user="postgres", password=password
    )
    tag = "duckbridge_snapshot_probe"
    monkeypatch.setenv(
        "DUCKBRIDGE_SYNTHETIC_DSN",
        psycopg.conninfo.make_conninfo(synthetic_postgres, application_name=tag),
    )
    config = native_example(example, local_native_extension, "postgres_query")
    config["datasets"] = config["datasets"][:1]
    example.write_text(yaml.safe_dump(config))
    (example.parent / "sql/customers_remote.sql").write_text("""
        SELECT id, name FROM synthetic.snapshot_probe
        CROSS JOIN pg_advisory_xact_lock(96325)
        """)
    with psycopg.connect(admin_dsn, autocommit=True) as admin:
        admin.execute("CREATE TABLE synthetic.snapshot_probe AS SELECT * FROM synthetic.customers")
        try:
            admin.execute("GRANT SELECT ON synthetic.snapshot_probe TO duckbridge_reader")
            admin.execute("SELECT pg_advisory_lock(96325)")
            with subprocess.Popen(
                [sys.executable, "-m", "duckbridge.cli", "--config", str(example), "run"],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            ) as child:
                try:
                    await_backend(synthetic_postgres, tag, wait_event="advisory")
                    admin.execute(
                        "INSERT INTO synthetic.snapshot_probe VALUES (99, 'arrived later')"
                    )
                    admin.execute("SELECT pg_advisory_unlock(96325)")
                    stdout, stderr = child.communicate(timeout=10)
                    assert child.returncode == 0, (stdout, stderr)
                finally:
                    if child.poll() is None:
                        child.kill()
                        child.communicate(timeout=5)
            result = history(load_config(example), 1)[0]["datasets"][0]
            assert result["source_count"] == result["row_count"] == 12
            assert admin.execute("SELECT count(*) FROM synthetic.snapshot_probe").fetchone() == (
                13,
            )
        finally:
            admin.execute("SELECT pg_advisory_unlock_all()")
            admin.execute("DROP TABLE synthetic.snapshot_probe")


def test_exact_distinct_resource_exhaustion_preserves_publication(
    example: Path, synthetic_postgres: str
) -> None:
    plan = load_config(example)
    previous = run(plan)
    cfg = yaml.safe_load(example.read_text())
    cfg["workspace"].update(memory_mb=32, spill_mb=0, threads=1)
    gold = next(dataset for dataset in cfg["datasets"] if dataset["layer"] == "gold")
    gold["columns"] = [{"source": "n", "target": "n", "type": "BIGINT"}]
    gold["rules"] = []
    (relation,) = gold["depends_on"]
    (example.parent / gold["sql"]).write_text(f"""
        SELECT count(DISTINCT concat(q.customer_id, ':', r.i, ':', md5(r.i::VARCHAR))) AS n
        FROM {relation} q CROSS JOIN range(1000000) r(i)
    """)
    example.write_text(yaml.safe_dump(cfg))
    with pytest.raises(RunError, match="workspace_(memory|spill)_exhausted"):
        run(load_config(example))
    with duckdb.connect(str(plan.path), read_only=True) as db:
        assert db.execute("SELECT run_id FROM ops.publication_receipts").fetchone() == (previous,)
        assert db.execute("SELECT count(*) FROM gold.customer_sales").fetchone() == (12,)


def test_source_connection_exhaustion_preserves_publication(
    example: Path, synthetic_postgres: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    from uuid import uuid4

    from psycopg import sql
    from psycopg.conninfo import make_conninfo

    admin_secret = os.getenv("DUCKBRIDGE_ADMIN_PASSWORD")
    if not admin_secret:
        pytest.skip("isolated source administrator password required")
    previous = run(load_config(example))
    before = snapshot(example)
    role = "limited_" + uuid4().hex
    password = uuid4().hex
    admin_dsn = make_conninfo(synthetic_postgres, user="postgres", password=admin_secret)
    limited = make_conninfo(synthetic_postgres, user=role, password=password)
    with psycopg.connect(admin_dsn, autocommit=True) as admin:
        admin.execute(
            sql.SQL("CREATE ROLE {} LOGIN PASSWORD {} CONNECTION LIMIT 1").format(
                sql.Identifier(role), sql.Literal(password)
            )
        )
        try:
            admin.execute(sql.SQL("GRANT duckbridge_reader TO {}").format(sql.Identifier(role)))
            with psycopg.connect(limited) as held:
                assert held.execute("SELECT 1").fetchone() == (1,)
                monkeypatch.setenv("DUCKBRIDGE_SYNTHETIC_DSN", limited)
                with pytest.raises(RunError, match="source_database_error"):
                    run(load_config(example))
        finally:
            admin.execute(sql.SQL("DROP ROLE {}").format(sql.Identifier(role)))
    assert snapshot(example) == before
    with duckdb.connect(str(load_config(example).path), read_only=True) as db:
        assert db.execute("SELECT run_id FROM ops.publication_receipts").fetchone() == (previous,)


@pytest.mark.parametrize("step", ["raw_customers", "silver_order_items"])
def test_kill_at_dataset_phase_boundary_preserves_native_commit(
    example: Path, synthetic_postgres: str, step: str
) -> None:
    from duckbridge.storage import initialize, writer

    plan = load_config(example)
    previous = run(plan)
    before = snapshot(example)
    completed = subprocess.run(
        [
            sys.executable,
            "-c",
            """
import os
import sys
from pathlib import Path
from duckbridge.config import load_config
from duckbridge.runner import run_locked
from duckbridge.storage import initialize, writer
plan = load_config(Path(sys.argv[1]))
def stop(kind, key, fields):
    if kind == "step_started" and key == sys.argv[2]:
        os._exit(67)
with writer(plan) as db:
    initialize(db)
    run_locked(db, plan, "phase_failure", progress=stop)
""",
            str(example),
            step,
        ],
        timeout=15,
        check=False,
    )
    assert completed.returncode == 67
    with writer(plan) as db:
        initialize(db)
        assert db.execute("SELECT run_id FROM ops.publication_receipts").fetchone() == (previous,)
        assert db.execute(
            "SELECT status FROM ops.runs WHERE run_id='phase_failure'"
        ).fetchone() == ("abandoned",)
    assert snapshot(example) == before
