from __future__ import annotations

import hashlib
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import duckdb
import psycopg
import pytest
import yaml
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo
from test_metadata import metadata_db as metadata_db

from duckbridge.config import load_config
from duckbridge.metadata import activate, connect, import_revision
from duckbridge.orchestration import execute, reconcile, serve_current
from duckbridge.runner import run
from duckbridge.storage import BusyError, RunError, initialize, writer


@pytest.fixture
def serving(
    example: Path, request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch
) -> Iterator[tuple[Path, str, str]]:
    dsn = os.getenv("DUCKBRIDGE_TEST_FDW_DSN")
    mount = os.getenv("DUCKBRIDGE_TEST_FDW_MOUNT")
    if not dsn or not mount:
        pytest.skip("start the isolated PostgreSQL 15 FDW fixture")
    request.getfixturevalue("metadata_db")
    fields = conninfo_to_dict(dsn)
    assert fields.get("host") == "127.0.0.1" and fields.get("dbname") == "postgres"
    assert fields.get("user") == "postgres" and not fields.keys() & {"hostaddr", "service"}
    key = uuid4().hex
    database, registrar, group, reader = (prefix + key for prefix in ("s_", "r_", "g_", "a_"))
    password = uuid4().hex
    with TemporaryDirectory(dir=mount) as directory, psycopg.connect(dsn, autocommit=True) as root:
        path = Path(directory)
        path.chmod(0o755)
        demo = path / "demo"
        shutil.copytree(example.parent, demo)
        demo.chmod(0o755)
        (demo / "state").mkdir(mode=0o755, exist_ok=True)
        (demo / "state").chmod(0o755)
        current = demo / example.name
        native_path = f"/workspace_ro/{path.name}/demo/state/analytics.duckdb"
        config = yaml.safe_load(current.read_text())
        config["workspace"]["busy_timeout_ms"] = 200
        current.write_text(yaml.safe_dump(config))
        plan = load_config(current)
        with writer(plan) as native:
            initialize(native)
        plan.path.chmod(0o644)  # disposable mount, PostgreSQL runs with a different UID

        settings = {
            "serving_target": {
                "dsn_env": "TEST_SERVING_DSN",
                "database_path": native_path,
                "reader_role": group,
            },
            "serving": [
                {
                    "dataset": "gold_customer_sales",
                    "server_ref": "gold_local",
                    "schema_name": "gold_api",
                    "table_name": "sales",
                }
            ],
        }
        (demo / "serving.yaml").write_text(yaml.safe_dump(settings))
        root.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(database)))
        for role in (registrar, reader):
            root.execute(
                sql.SQL("CREATE ROLE {} LOGIN PASSWORD {}").format(
                    sql.Identifier(role), sql.Literal(password)
                )
            )
        root.execute(sql.SQL("CREATE ROLE {} NOLOGIN").format(sql.Identifier(group)))
        root.execute(
            sql.SQL("GRANT {} TO {}").format(sql.Identifier(group), sql.Identifier(reader))
        )
        db = make_conninfo(dsn, dbname=database)
        monkeypatch.setenv("TEST_SERVING_DSN", make_conninfo(db, user=registrar, password=password))
        try:
            with psycopg.connect(db, autocommit=True) as admin:
                admin.execute("CREATE SCHEMA fdw; REVOKE ALL ON SCHEMA fdw FROM PUBLIC")
                admin.execute("CREATE EXTENSION duckdb_fdw WITH SCHEMA fdw VERSION '2.0.2'")
                admin.execute(
                    sql.SQL("CREATE SCHEMA gold_api AUTHORIZATION {}").format(
                        sql.Identifier(registrar)
                    )
                )
                admin.execute(
                    sql.SQL("""
                    CREATE SERVER gold_local FOREIGN DATA WRAPPER duckdb_fdw
                    OPTIONS (database {},force_readonly 'true')
                """).format(sql.Literal(native_path))
                )
                admin.execute(
                    sql.SQL("GRANT USAGE ON SCHEMA fdw TO {}").format(sql.Identifier(registrar))
                )
                admin.execute(
                    sql.SQL("GRANT USAGE ON FOREIGN SERVER gold_local TO {}").format(
                        sql.Identifier(registrar)
                    )
                )
            yield current, db, make_conninfo(db, user=reader, password=password)
        finally:
            root.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(database)))
            for name in (reader, group, registrar):
                root.execute(sql.SQL("DROP ROLE {}").format(sql.Identifier(name)))


def activate_serving(example: Path) -> None:
    with connect() as pg:
        revision = import_revision(pg, example, "default", example.with_name("serving.yaml"))
        activate(pg, "default", revision)


def add_columns(example: Path) -> None:
    config = yaml.safe_load(example.read_text())
    dataset = next(d for d in config["datasets"] if d["id"] == "gold_customer_sales")
    for name, kind in (
        ("observed", "TIMESTAMP"),
        ("event_time", "TIMESTAMPTZ"),
        ("note", "VARCHAR"),
    ):
        dataset["columns"].append({"source": name, "target": name, "type": kind})
    example.write_text(yaml.safe_dump(config))
    query = example.parent / "sql/customer_sales.sql"
    query.write_text(f"""
        SELECT *, TIMESTAMP '2025-01-02 10:11:12.123456' AS observed,
        TIMESTAMPTZ '2025-01-02 10:11:12.654321+05:30' AS event_time,
        CASE WHEN customer_id % 2 = 0 THEN NULL ELSE 'café' END AS note
        FROM ({query.read_text().strip().rstrip(";")}) AS sales
    """)


def test_registration_refresh_receipts_and_security(
    serving: tuple[Path, str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    example, admin_dsn, reader_dsn = serving
    path = load_config(example).path
    activate_serving(example)
    with connect() as pg, monkeypatch.context() as patch:
        patch.delenv("TEST_SERVING_DSN")
        first = execute(pg, "default", "first")
        assert first["state"] == "PARTIAL" and first["current_step"] == "@serving", first
        assert first["diagnostic"] == "serving_dsn_missing"
    with connect() as pg:
        settled = reconcile(pg, "default", "first")
        assert settled["run_id"] == first["run_id"] and settled["state"] == "SUCCESS", settled
        for validate in (True, False):
            assert (
                serve_current(pg, "default", None, validate_only=validate)["mappings"][0]["status"]
                == "UNCHANGED"
            )
    with duckdb.connect(str(path), read_only=True) as db:
        assert db.execute("SELECT count(*) FROM ops.publication_receipts").fetchone() == (1,)
    cli = subprocess.run(
        [sys.executable, "-m", "duckbridge.cli", "metadata", "serving", "validate"],
        check=True,
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert json.loads(cli.stdout)["mappings"][0]["status"] == "UNCHANGED"
    with psycopg.connect(admin_dsn, autocommit=True) as admin:
        relation = admin.execute("""
            SELECT oid,relkind,pg_relation_filenode(oid) FROM pg_class WHERE oid='gold_api.sales'::regclass
        """).fetchone()
        assert relation is not None and relation[1:] == ("f", None)
        admin.execute("CREATE VIEW gold_api.dependent AS SELECT revenue FROM gold_api.sales")
    before = hashlib.sha256(path.read_bytes()).digest()
    with psycopg.connect(reader_dsn, autocommit=True) as reader:
        for statement in (
            "DELETE FROM gold_api.sales",
            "ALTER FOREIGN TABLE gold_api.sales OPTIONS (SET \"table\" 'raw.orders')",
            "CREATE FOREIGN TABLE gold_api.raw (id int) SERVER gold_local OPTIONS (\"table\" 'raw.orders')",
            "SELECT * FROM raw.orders",
            "SELECT fdw.duckdb_execute('gold_local','SELECT * FROM raw.orders')",
            "SELECT pg_read_binary_file('/workspace_ro/analytics.duckdb')",
        ):
            with pytest.raises(psycopg.Error):
                reader.execute(statement)
        assert reader.execute("SELECT count(*) FROM gold_api.sales").fetchone() == (12,)
    with psycopg.connect(admin_dsn, autocommit=True) as admin:
        with pytest.raises(psycopg.Error, match="does not allow updates"):
            admin.execute("UPDATE gold_api.sales SET revenue=0")
    assert hashlib.sha256(path.read_bytes()).digest() == before

    add_columns(example)
    activate_serving(example)
    with connect() as pg:
        later = execute(pg, "default", "later")
        assert later["state"] == "SUCCESS", later
        result = later["serving_receipt"]["mappings"][0]
        assert result["status"] == "UNCHANGED" and result["signature"] != result["native_signature"]
    options_file = example.with_name("serving.yaml")
    options = yaml.safe_load(options_file.read_text())
    options["serving"][0]["allow_additive"] = True
    options_file.write_text(yaml.safe_dump(options))
    activate_serving(example)
    with connect() as pg:
        result = serve_current(pg, "default", None, validate_only=False)["mappings"][0]
        assert (
            result["status"] == "ADDED_COLUMNS"
            and result["signature"] == result["native_signature"]
        )
    with psycopg.connect(admin_dsn, autocommit=True) as admin:
        assert admin.execute("SELECT 'gold_api.sales'::regclass::oid").fetchone() == (relation[0],)
        assert admin.execute("SELECT count(*) FROM gold_api.dependent").fetchone() == (12,)
    with (
        psycopg.connect(reader_dsn, autocommit=True) as reader,
        duckdb.connect(str(path), read_only=True) as db,
    ):
        db.execute("SET TimeZone='UTC'")
        assert (
            reader.execute("SELECT * FROM gold_api.sales ORDER BY customer_id").fetchall()
            == db.execute("SELECT * FROM gold.customer_sales ORDER BY customer_id").fetchall()
        )
    config = yaml.safe_load(example.read_text())
    gold = next(d for d in config["datasets"] if d["id"] == "gold_customer_sales")
    next(c for c in gold["columns"] if c["target"] == "note")["target"] = "renamed"
    example.write_text(yaml.safe_dump(config))
    with pytest.raises(RunError, match="serving_incompatible_publication"):
        run(load_config(example))


def test_catalog_rollback_and_missing_file(serving: tuple[Path, str, str]) -> None:
    example, admin_dsn, _ = serving
    opts = example.with_name("serving.yaml")
    settings = yaml.safe_load(opts.read_text())
    settings["serving"].append({**settings["serving"][0], "table_name": "z_conflict"})
    opts.write_text(yaml.safe_dump(settings))
    activate_serving(example)
    with psycopg.connect(admin_dsn, autocommit=True) as admin, connect() as pg:
        admin.execute("CREATE TABLE gold_api.z_conflict(id int)")
        partial = execute(pg, "default", "rollback")
        assert (
            partial["state"] == "PARTIAL"
            and partial["diagnostic"] == "serving_destination_conflict"
        ), partial
        assert admin.execute("SELECT to_regclass('gold_api.sales')").fetchone() == (None,)
        path = load_config(example).path
        backup = path.with_suffix(".offline")
        path.rename(backup)
        try:
            assert (
                reconcile(pg, "default", "rollback")["diagnostic"] == "metadata_workspace_missing"
            )
        finally:
            backup.rename(path)
        admin.execute("DROP TABLE gold_api.z_conflict")
        assert reconcile(pg, "default", "rollback")["state"] == "SUCCESS"
    with duckdb.connect(str(path), read_only=True) as db:
        assert db.execute("SELECT count(*) FROM ops.publication_receipts").fetchone() == (1,)


def test_reader_transactions_and_termination(serving: tuple[Path, str, str]) -> None:
    example, admin_dsn, reader_dsn = serving
    plan = load_config(example)
    activate_serving(example)
    with connect() as pg:
        result = execute(pg, "default", "locking")
        assert result["state"] == "SUCCESS", result
    with (
        psycopg.connect(admin_dsn, autocommit=True) as admin,
        psycopg.connect(reader_dsn) as reader,
    ):
        pid = reader.info.backend_pid
        for action in ("commit", "rollback"):
            assert reader.execute("SELECT count(*) FROM gold_api.sales").fetchone() == (12,)
            assert reader.execute("SHOW duckdb_fdw.keep_connection").fetchone() == ("off",)
            assert admin.execute(
                "SELECT state FROM pg_stat_activity WHERE pid=%s", [pid]
            ).fetchone() == ("idle in transaction",)
            with pytest.raises(BusyError) as err:
                run(plan)
            assert err.value.category == "native_file" and 150 <= err.value.elapsed_ms < 2000
            assert reader.execute("SELECT count(*) FROM gold_api.sales").fetchone() == (12,)
            getattr(reader, action)()
            run(plan)
            assert reader.info.backend_pid == pid
        with ThreadPoolExecutor(max_workers=1) as pool:
            pending = pool.submit(
                reader.execute, "SELECT pg_sleep(10), revenue FROM gold_api.sales LIMIT 1"
            )
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline:
                if admin.execute(
                    "SELECT wait_event FROM pg_stat_activity WHERE pid=%s", [pid]
                ).fetchone() == ("PgSleep",):
                    break
                time.sleep(0.02)
            else:
                pytest.fail("FDW query did not reach active sleep")
            with pytest.raises(BusyError):
                run(plan)
            assert admin.execute("SELECT pg_cancel_backend(%s)", [pid]).fetchone() == (True,)
            with pytest.raises(psycopg.errors.QueryCanceled):
                pending.result(timeout=5)
        reader.rollback()
        run(plan)
        assert reader.execute("SELECT count(*) FROM gold_api.sales").fetchone() == (12,)
        # Explicit parameter ACLs affect privileged settings but cannot make USERSET privileged.
        admin.execute("SELECT fdw.duckdb_fdw_runtime_fingerprint()")
        admin.execute('REVOKE SET ON PARAMETER "duckdb_fdw.keep_connection" FROM PUBLIC')
        # The retained lock survives COMMIT on the idle backend.
        reader.execute("SET duckdb_fdw.keep_connection=on")
        reader.execute("SELECT count(*) FROM gold_api.sales")
        reader.commit()
        with pytest.raises(BusyError):
            run(plan)
        reader.execute("SET duckdb_fdw.keep_connection=off")
        reader.commit()
        run(plan)
        reader.execute("SELECT count(*) FROM gold_api.sales")
        assert admin.execute("SELECT pg_terminate_backend(%s,5000)", [pid]).fetchone() == (True,)
        reader.close()
        run(plan)


def test_writer_crash_leaves_old_gold_until_recovered(serving: tuple[Path, str, str]) -> None:
    example, _, reader_dsn = serving
    activate_serving(example)
    with connect() as pg:
        assert execute(pg, "default", "visible")["state"] == "SUCCESS"
    query = example.parent / "sql/customer_sales.sql"
    query.write_text(query.read_text().replace("sum(net_amount)", "sum(net_amount) + 10"))
    statement = "SELECT revenue FROM gold_api.sales WHERE customer_id=1"
    with psycopg.connect(reader_dsn, autocommit=True) as reader:
        before = reader.execute(statement).fetchone()
        assert before is not None
        crashed = subprocess.run(
            [
                sys.executable,
                "-c",
                """
import os, signal, sys
from pathlib import Path
from duckbridge.config import load_config
from duckbridge.runner import run
run(load_config(Path(sys.argv[1])), before_commit=lambda: os.kill(os.getpid(), signal.SIGKILL))
""",
                str(example),
            ],
            timeout=15,
            check=False,
        )
        assert crashed.returncode == -signal.SIGKILL
        plan = load_config(example)
        with writer(plan) as db:
            initialize(db)
            assert db.execute("SELECT count(*) FROM ops.publication_receipts").fetchone() == (1,)
        with writer(plan):
            with pytest.raises(psycopg.Error, match="lock"):
                reader.execute(statement)
        assert reader.execute(statement).fetchone() == before
        run(plan)
        assert reader.execute(statement).fetchone() == (before[0] + 10,)


@pytest.mark.parametrize("mode", ["session", "transaction"])
def test_pgbouncer_releases_the_native_reader(
    serving: tuple[Path, str, str], tmp_path: Path, mode: str
) -> None:
    binary = os.getenv("DUCKBRIDGE_TEST_PGBOUNCER") or shutil.which("pgbouncer")
    if not binary:
        pytest.skip("PgBouncer binary unavailable")
    example, _, reader_dsn = serving
    activate_serving(example)
    with connect() as pg:
        assert execute(pg, "default", mode)["state"] == "SUCCESS"
    fields = conninfo_to_dict(reader_dsn)
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    auth = tmp_path / "pool-users"
    auth.touch(mode=0o600)
    auth.write_text(f'"{fields["user"]}" "{fields["password"]}"\n')
    config = tmp_path / "pgbouncer.ini"
    config.write_text(f"""
[databases]
gold = host=127.0.0.1 port={fields["port"]} dbname={fields["dbname"]} pool_size=1
[pgbouncer]
listen_addr=127.0.0.1
listen_port={port}
unix_socket_dir=
auth_type=plain
auth_file={auth}
pool_mode={mode}
""")
    with subprocess.Popen(
        [binary, str(config)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
    ) as pool:
        try:
            deadline = time.monotonic() + 5
            while True:
                try:
                    with socket.create_connection(("127.0.0.1", port), timeout=0.1):
                        break
                except OSError:
                    if pool.poll() is not None or time.monotonic() >= deadline:
                        pytest.fail("PgBouncer did not start")
                    time.sleep(0.05)
            client = make_conninfo(reader_dsn, dbname="gold", port=port)
            with psycopg.connect(client, prepare_threshold=None) as reader:
                first = reader.execute(
                    "SELECT pg_backend_pid(), count(*) FROM gold_api.sales"
                ).fetchone()
                assert first is not None and first[1] == 12
                reader.commit()
                run(load_config(example))
                second = reader.execute(
                    "SELECT pg_backend_pid(), count(*) FROM gold_api.sales"
                ).fetchone()
                assert second == first
                reader.rollback()
                run(load_config(example))
        finally:
            pool.terminate()
            pool.wait(timeout=5)


def test_kill_after_serving_commit_reconciles_without_republication(
    serving: tuple[Path, str, str],
) -> None:
    example, _, reader_dsn = serving
    activate_serving(example)
    code = """
import os, signal
from duckbridge import orchestration
from duckbridge.metadata import connect
original = orchestration.refresh
def killed(*args, **kwargs):
    original(*args, **kwargs)
    os.kill(os.getpid(), signal.SIGKILL)
orchestration.refresh = killed
with connect() as pg:
    orchestration.execute(pg, 'default', 'serving-ack')
"""
    child = subprocess.run([sys.executable, "-c", code], timeout=25, check=False)
    assert child.returncode == -signal.SIGKILL
    with psycopg.connect(reader_dsn) as reader:
        assert reader.execute("SELECT count(*) FROM gold_api.sales").fetchone() == (12,)
    with connect() as pg:
        recovered = reconcile(pg, "default", "serving-ack")
        assert recovered["state"] == "SUCCESS" and recovered["serving_receipt"]
    with duckdb.connect(str(load_config(example).path), read_only=True) as db:
        assert db.execute("SELECT count(*) FROM ops.publication_receipts").fetchone() == (1,)
