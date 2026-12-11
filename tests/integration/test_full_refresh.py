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
