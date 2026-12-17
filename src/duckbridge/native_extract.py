"""Trusted PostgreSQL extraction worker and native scratch-file handoff."""

from __future__ import annotations

import ctypes
import hashlib
import json
import os
import signal
import stat
import subprocess
import sys
from pathlib import Path

import duckdb
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from .config import DECIMAL, Dataset, PostgresExtension, Source, Workspace, quote
from .storage import RunError


def literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def prepare_extension(spec: PostgresExtension, directory: Path) -> Path:
    # Load only the copy we hashed, retaining the canonical extension entry-point name.
    target = directory / "postgres_scanner.duckdb_extension"
    try:
        descriptor = os.open(spec.path, os.O_RDONLY | os.O_NONBLOCK)
        with os.fdopen(descriptor, "rb") as source:
            info = os.fstat(source.fileno())
            limit = 128 * 1024 * 1024
            if not stat.S_ISREG(info.st_mode) or info.st_size > limit:
                raise RunError("postgres_extension_invalid_file")
            with target.open("xb") as output:
                # Bound the copy even if another process appends after fstat.
                remaining = limit + 1
                while remaining and (block := source.read(min(1024 * 1024, remaining))):
                    output.write(block)
                    remaining -= len(block)
                if not remaining:
                    raise RunError("postgres_extension_invalid_file")
        with target.open("rb") as content:
            digest = hashlib.file_digest(content, "sha256").hexdigest()
    except OSError:
        raise RunError("postgres_extension_unavailable") from None
    if digest != spec.sha256:
        raise RunError("postgres_extension_digest_mismatch")
    return target


def extract_native(
    artifact: Path,
    extension_path: Path,
    extension: PostgresExtension,
    workspace: Workspace,
    dataset: Dataset,
    source: Source,
    remote_sql: str | None,
    *,
    lease_fd: int | None = None,
) -> tuple[int, int | None]:
    request = {
        "parent_pid": os.getpid(),
        "artifact": str(artifact),
        "extension_path": str(extension_path),
        "allow_unsigned": extension.allow_unsigned_local_build,
        "workspace": workspace.model_dump(),
        "dataset": dataset.model_dump(),
        "source": source.model_dump(),
        "remote_sql": remote_sql,
    }
    try:
        result = subprocess.run(
            [sys.executable, "-m", "duckbridge.native_extract"],
            input=json.dumps(request),
            capture_output=True,
            text=True,
            timeout=source.extraction_timeout_s,
            check=False,
            pass_fds=() if lease_fd is None else (lease_fd,),
        )
    except subprocess.TimeoutExpired:
        raise RunError("source_elapsed_timeout") from None
    if result.returncode:
        raise RunError("native_extraction_worker_failed")
    try:
        response = json.loads(result.stdout)
    except ValueError:
        raise RunError("native_extraction_worker_failed") from None
    if "error" in response:
        raise RunError(response["error"])
    return response["rows"], response["source_count"]


def source_conninfo(source: Source) -> str:
    dsn = os.environ.get(source.dsn_env)
    if not dsn:
        raise RunError("source_secret_missing")
    options = conninfo_to_dict(dsn)
    if (
        "service" in options
        or os.environ.get("PGSERVICE")
        or not options.get("host")
        or any("," in str(options.get(key, "")) for key in ("host", "hostaddr"))
        or "," in os.environ.get("PGHOSTADDR", "")
    ):
        raise RunError("native_source_requires_one_explicit_host")
    return make_conninfo(
        dsn,
        connect_timeout=source.connect_timeout_s,
        options=(
            f"-c statement_timeout={source.statement_timeout_s * 1000} "
            f"-c idle_in_transaction_session_timeout={source.idle_timeout_s * 1000} "
            "-c default_transaction_read_only=on -c timezone=UTC "
            "-c client_connection_check_interval=100"
        ),
    )


def compatible(actual: str, expected: str) -> bool:
    if actual == expected or (actual == "TIMESTAMP WITH TIME ZONE" and expected == "TIMESTAMPTZ"):
        return True
    source, target = DECIMAL.fullmatch(actual), DECIMAL.fullmatch(expected)
    if source and target:
        precision, scale = map(int, source.groups())
        width, fractional = map(int, target.groups())
        return scale <= fractional and precision - scale <= width - fractional
    return False


def materialize(
    db: duckdb.DuckDBPyConnection, dataset: Dataset, remote_sql: str | None
) -> tuple[int, int | None]:
    spec = dataset.extract
    assert spec is not None
    projection = ", ".join(quote(column.source) for column in dataset.columns)
    if remote_sql is None:
        relation = f"source.{quote(spec.schema_name)}.{quote(spec.table)}"
        remote_relation = f"{quote(spec.schema_name)}.{quote(spec.table)}"
        remote_count = f"SELECT count(*) FROM {remote_relation}"
        count_query = f"SELECT * FROM postgres_query('source', {literal(remote_count)})"
    else:
        remote_relation = f"(\n{remote_sql}\n) AS duckbridge_input"
        explicit = f"SELECT {projection} FROM {remote_relation}"
        relation = f"postgres_query('source', {literal(explicit)})"
        remote_count = f"SELECT count(*) FROM {remote_relation}"
        count_query = f"SELECT * FROM postgres_query('source', {literal(remote_count)})"

    query = f"SELECT {projection} FROM {relation}"
    db.begin()
    if spec.count_exact:
        snapshot = db.execute("""
            SELECT * FROM postgres_query('source', $$
                SELECT current_setting('transaction_isolation'),
                       current_setting('transaction_read_only')
            $$)
            """).fetchone()
        if snapshot != ("repeatable read", "on"):
            raise RunError("source_snapshot_not_verified")
    types = db.execute(f"DESCRIBE {query}").fetchall()
    for observed, column in zip(types, dataset.columns, strict=True):
        if not compatible(observed[1], column.type):
            raise RunError("source_type_mismatch")
    source_count = None
    if spec.count_exact:
        result = db.execute(count_query).fetchone()
        assert result is not None
        source_count = result[0]
    mapped = ", ".join(
        f"CAST({quote(c.source)} AS {c.type}) AS {quote(c.target)}" for c in dataset.columns
    )
    db.execute(f"CREATE TABLE {quote(dataset.id)} AS SELECT {mapped} FROM (\n{query}\n)")
    rows = db.execute(f"SELECT count(*) FROM {quote(dataset.id)}").fetchone()
    assert rows is not None
    db.commit()
    db.execute("DETACH source")
    return rows[0], source_count


def worker(request: dict) -> tuple[int, int | None]:
    workspace = Workspace.model_validate(request["workspace"])
    source = Source.model_validate(request["source"])
    dataset = Dataset.model_validate(request["dataset"])
    conninfo = source_conninfo(source)
    options: dict[str, str | bool | int | float | list[str]] = {
        "threads": str(workspace.threads),
        "memory_limit": f"{workspace.memory_mb}MiB",
        "max_temp_directory_size": f"{workspace.spill_mb}MiB",
        "autoinstall_known_extensions": "false",
        "autoload_known_extensions": "false",
        "allow_unsigned_extensions": str(request["allow_unsigned"]).lower(),
    }
    with duckdb.connect(request["artifact"], config=options) as db:
        try:
            db.execute(f"LOAD {literal(request['extension_path'])}")
        except duckdb.Error:
            raise RunError("postgres_extension_load_failed") from None
        db.execute("SET TimeZone = 'UTC'")
        db.execute("SET pg_pool_max_connections = ?", [source.connection_limit])
        db.execute("SET pg_pool_acquire_mode = 'wait'")
        db.execute("SET pg_pool_wait_timeout_millis = ?", [source.connect_timeout_s * 1000])
        db.execute("SET pg_statement_timeout_millis = ?", [source.statement_timeout_s * 1000])
        db.execute("SET pg_idle_in_transaction_timeout_millis = ?", [source.idle_timeout_s * 1000])
        # Exact counting uses a single read-only REPEATABLE READ connection.
        db.execute("SET pg_use_ctid_scan = false")
        db.execute(
            f"ATTACH {literal(conninfo)} AS source "
            "(TYPE POSTGRES, READ_ONLY, ISOLATION_LEVEL 'REPEATABLE READ')"
        )
        return materialize(db, dataset, request["remote_sql"])


def main() -> None:
    result: dict[str, int | str | None]
    try:
        request = json.load(sys.stdin)
        # Prevent an abruptly killed runner from leaving a source scan running.
        if sys.platform == "linux":
            libc = ctypes.CDLL(None, use_errno=True)
            if libc.prctl(1, signal.SIGKILL, 0, 0, 0) != 0:
                raise RunError("native_parent_watch_failed")
            if os.getppid() != request["parent_pid"]:
                return
        if request["allow_unsigned"]:
            # The reviewed local build resolves symbols from the pinned Python wheel.
            ctypes.CDLL(duckdb._duckdb.__file__, mode=ctypes.RTLD_GLOBAL)
        rows, count = worker(request)
        result = {"rows": rows, "source_count": count}
    except RunError as exc:
        result = {"error": str(exc)}
    except duckdb.Error as exc:
        # PostgreSQL messages may contain credentials, SQL, or source data.
        message = str(exc).lower()
        if "statement timeout" in message:
            result = {"error": "source_statement_timeout"}
        else:
            result = {"error": "native_source_error"}
    except Exception:
        result = {"error": "native_extraction_worker_failed"}
    print(json.dumps(result))


if __name__ == "__main__":
    main()
