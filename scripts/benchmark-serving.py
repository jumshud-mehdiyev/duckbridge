"""Run repeatable warm local-file serving measurements on the disposable FDW fixture."""

from __future__ import annotations

import json
import math
import os
import resource
import statistics
import subprocess
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from uuid import uuid4

import duckdb
import psycopg
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo

QUERIES = {
    "lookup": "SELECT id, amount, local_time, event_time, note FROM {table} WHERE id IN (19, 23, 46)",
    "scan_summary": "SELECT count(*), sum(length(note)), sum(amount) FROM {table}",
    "grouped": "SELECT bucket, count(*), sum(amount) FROM {table} GROUP BY bucket ORDER BY bucket",
}


def fixture(path: Path, rows: int) -> None:
    with duckdb.connect(str(path), config={"threads": 2}) as db:
        db.execute("CREATE SCHEMA gold")
        db.execute(
            """
            CREATE TABLE gold.metrics AS
            SELECT id::integer AS id, (id % 32)::integer AS bucket,
                   CASE WHEN id % 17 <> 0 THEN (id * 0.13 - 200)::decimal(18,2) END AS amount,
                   TIMESTAMP '2025-01-01 00:00:00.123456' + id * INTERVAL '1 second' AS local_time,
                   TIMESTAMPTZ '2025-01-01 00:00:00.654321+05:30' + id * INTERVAL '1 second' AS event_time,
                   CASE WHEN id % 23 <> 0 THEN repeat('café', 1 + (id % 31)::int) END AS note
            FROM range(?) AS source(id)
        """,
            [rows],
        )
    path.chmod(0o644)


def metrics(pid: int) -> dict:
    container = os.getenv("DUCKBRIDGE_TEST_FDW_CONTAINER")
    if not container:
        return {}
    subprocess_result = subprocess.run(
        [
            "docker",
            "exec",
            container,
            "sh",
            "-c",
            r'awk "/VmHWM/ {print \$2}" /proc/"$1"/status; cat /proc/"$1"/stat',
            "metrics",
            str(pid),
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    peak, stat = subprocess_result.stdout.splitlines()
    fields = stat.split(") ", 1)[1].split()
    return {"backend_peak_kib": int(peak), "backend_cpu_ticks": int(fields[11]) + int(fields[12])}


def measure(
    engine: str, reps: int, query: str, path: Path, dsn: str
) -> tuple[list[tuple], list[float], dict]:
    if engine == "fdw":
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute("SET TIME ZONE 'UTC'")
            remote = query.format(table="gold_api.metrics")
            expected = conn.execute(remote).fetchall()
            before = metrics(conn.info.backend_pid)
            samples = []
            for _ in range(reps):
                start = time.perf_counter()
                result = conn.execute(remote).fetchall()
                samples.append((time.perf_counter() - start) * 1e3)
                assert result == expected
            after = metrics(conn.info.backend_pid)
            if before:
                after["backend_cpu_ticks"] -= before["backend_cpu_ticks"]
            return expected, samples, after

    with duckdb.connect(str(path), read_only=True, config={"threads": 2}) as db:
        db.execute("SET TimeZone='UTC'")
        native = query.format(table="gold.metrics")
        expected = db.execute(native).fetchall()
        before_cpu = time.thread_time()
        samples = []
        for _ in range(reps):
            start = time.perf_counter()
            result = db.execute(native).fetchall()
            samples.append((time.perf_counter() - start) * 1e3)
            assert result == expected
        return (
            expected,
            samples,
            {
                "process_peak_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                "client_thread_cpu_ms": (time.thread_time() - before_cpu) * 1e3,
            },
        )


def run(size: int, path: Path, dsn: str, mounted: str) -> None:
    fixture(path, size)
    with psycopg.connect(dsn, autocommit=True) as pg:
        pg.execute(
            sql.SQL("""
            CREATE SERVER native FOREIGN DATA WRAPPER duckdb_fdw
            OPTIONS (database {}, force_readonly 'true')
        """).format(sql.Literal(mounted))
        )
        pg.execute("""
            CREATE SCHEMA gold_api;
            CREATE FOREIGN TABLE gold_api.metrics (id integer, bucket integer, amount numeric(18,2),
                local_time timestamp, event_time timestamptz, note text) SERVER native OPTIONS ("table" 'gold.metrics')
        """)
        assert pg.execute("""
            SELECT relkind, pg_relation_filenode(oid) FROM pg_class
            WHERE oid='gold_api.metrics'::regclass
        """).fetchone() == ("f", None)
        for kind, query in QUERIES.items():
            plan = pg.execute(
                "EXPLAIN (VERBOSE,COSTS OFF) " + query.format(table="gold_api.metrics")
            ).fetchall()
            print(
                json.dumps({"rows": size, "query": kind, "plan": [line[0] for line in plan]}),
                flush=True,
            )
            for workers in (1, 4):
                expected = None
                for engine in ("duckdb", "fdw"):
                    with ThreadPoolExecutor(max_workers=workers) as pool:
                        futures = [
                            pool.submit(measure, engine, 15, query, path, dsn)
                            for _ in range(workers)
                        ]
                        observations = [f.result() for f in futures]
                    for result, _, _ in observations:
                        if expected is None:
                            expected = result
                        assert expected == result
                    samples = sorted(sample for _, values, _ in observations for sample in values)
                    print(
                        json.dumps(
                            {
                                "rows": size,
                                "file_bytes": path.stat().st_size,
                                "query": kind,
                                "engine": engine,
                                "workers": workers,
                                "n": len(samples),
                                "p50_ms": round(statistics.median(samples), 2),
                                "p95_ms": round(samples[math.ceil(0.95 * len(samples)) - 1], 2),
                                "resources": [values for _, _, values in observations],
                            }
                        ),
                        flush=True,
                    )


def main() -> None:
    dsn = os.environ["DUCKBRIDGE_TEST_FDW_DSN"]
    fields = conninfo_to_dict(dsn)
    if (
        fields.get("host") != "127.0.0.1"
        or fields.get("dbname") != "postgres"
        or fields.keys() & {"hostaddr", "service"}
    ):
        raise SystemExit("a disposable loopback fixture is required")
    root = Path(os.environ["DUCKBRIDGE_TEST_FDW_MOUNT"])
    for rows in (100_000, 1_000_000):
        database = "benchmark_" + uuid4().hex
        with (
            psycopg.connect(dsn, autocommit=True) as admin,
            tempfile.TemporaryDirectory(dir=root) as work,
        ):
            path = Path(work)
            path.chmod(0o755)
            admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(database)))
            target = make_conninfo(dsn, dbname=database)
            try:
                with psycopg.connect(target, autocommit=True) as pg:
                    pg.execute("CREATE EXTENSION duckdb_fdw VERSION '2.0.2'")
                    version = pg.execute(
                        "SELECT duckdb_fdw_runtime_fingerprint()->>'duckdb_version'"
                    ).fetchone()
                    assert version == ("v2.0.1",) and duckdb.__version__ == "2.0.1"
                run(
                    rows,
                    path / "metrics.duckdb",
                    target,
                    f"/workspace_ro/{path.name}/metrics.duckdb",
                )
            finally:
                admin.execute(
                    sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(database))
                )


if __name__ == "__main__":
    main()
