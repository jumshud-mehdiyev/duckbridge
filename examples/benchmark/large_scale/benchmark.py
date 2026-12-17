"""Benchmark DuckBridge against physical PostgreSQL event heaps."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import resource
import shutil
import signal
import subprocess
import sys
import time
from collections import defaultdict
from contextlib import ExitStack, contextmanager
from datetime import timedelta
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from threading import Event, Thread
from unittest.mock import patch
from uuid import uuid4

import duckdb
import psycopg
from configuration import ASSETS, GOLD, RELATIONS, SCHEMA, write_plan
from metrics import (
    CGROUP,
    RESERVE,
    assess,
    counter,
    delta,
    file_peaks,
    postgres_sample,
    process_io,
    system_sample,
)
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from duckbridge import runner
from duckbridge.config import load_config
from duckbridge.storage import RunError, initialize, writer

SCALES = (1, 10, 20, 30, 50, 75, 100, 300, 500, 1000)
ENGINES = ("psycopg", "attach", "postgres_query")
SOURCE = "DUCKBRIDGE_SYNTHETIC_DSN"
ORDER = " ORDER BY event_day, segment, channel, status"
INJECTED = "benchmark_precommit_failure"
QUERIES = {
    "count": "SELECT count(*) FROM events",
    "filtered": "SELECT count(*), sum(amount) FROM events WHERE status_id=2 AND channel_id=0",
    "grouped": "SELECT channel_id, status_id, count(*), sum(amount) FROM events GROUP BY 1, 2 ORDER BY 1, 2",
    "distinct": "SELECT count(DISTINCT business_key) FROM events",
    "joined_daily": (ASSETS / "gold.sql").read_text().strip() + ORDER,
}
INSERT = (ASSETS / "insert.sql").read_text()


def emit(**record):
    print(json.dumps(record, default=str, sort_keys=True), flush=True)


@contextmanager
def disk_watch(scratch):
    """Apply the same reserve during seeding, index builds, ETL and verification."""
    stop = Event()
    free_min = shutil.disk_usage(scratch).free

    def watch():
        nonlocal free_min
        while not stop.wait(0.25):
            free_min = min(free_min, shutil.disk_usage(scratch).free)
            if free_min < RESERVE:
                os.kill(os.getpid(), signal.SIGINT)
                return

    watcher = Thread(target=watch, daemon=True)
    watcher.start()
    try:
        yield
    finally:
        stop.set()
        watcher.join()
        emit(
            kind="disk_watch",
            sampled_disk_free_min_bytes=free_min,
            disk_reserve_bytes=RESERVE,
            reserve_reached=free_min < RESERVE,
        )


def fixture(pg, n, batch, scratch, *, omit_change_indexes):
    pg.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(SCHEMA)))
    pg.execute("SET TIME ZONE 'UTC'")
    pg.execute("SET statement_timeout = '30min'")
    pg.execute("SET lock_timeout = '5s'")
    pg.execute("SET max_parallel_workers_per_gather = 0")
    pg.execute("SET temp_file_limit = '1GB'")
    pg.execute("SET work_mem = '32MB'")
    pg.execute("SET maintenance_work_mem = '64MB'")
    pg.execute((ASSETS / "schema.sql").read_text())
    recent = pg.execute(
        "SELECT date_trunc('day', clock_timestamp()) - interval '1 hour'"
    ).fetchone()[0]
    seed(pg, 1, n, batch, n - n // 20, recent, recent, scratch)
    if not omit_change_indexes:
        pg.execute("CREATE INDEX events_changes ON events (changed_at, event_no)")
        pg.execute("CREATE INDEX events_period ON events (event_at, event_no)")
    for table in RELATIONS:
        pg.execute(sql.SQL("ANALYZE {}").format(sql.Identifier(table)))
    pg.execute(
        sql.SQL("GRANT USAGE ON SCHEMA {} TO duckbridge_reader").format(sql.Identifier(SCHEMA))
    )
    pg.execute(
        sql.SQL("GRANT SELECT ON ALL TABLES IN SCHEMA {} TO duckbridge_reader").format(
            sql.Identifier(SCHEMA)
        )
    )
    return recent


def seed(pg, first, last, batch, historical, recent, changed, scratch):
    for lower in range(first, last + 1, batch):
        if shutil.disk_usage(scratch).free < RESERVE:
            raise RuntimeError("disk reserve reached during seeding")
        pg.execute(
            INSERT,
            {
                "first": lower,
                "last": min(last, lower + batch - 1),
                "historical": historical,
                "recent": recent,
                "changed": changed,
            },
        )


def source_manifest(pg):
    names = [
        "server_version",
        "work_mem",
        "shared_buffers",
        "effective_cache_size",
        "max_parallel_workers_per_gather",
        "max_connections",
        "checkpoint_timeout",
        "max_wal_size",
        "block_size",
        "track_io_timing",
        "temp_file_limit",
    ]
    return {
        "settings": dict(
            pg.execute(
                "SELECT name, setting || coalesce(' ' || unit, '') FROM pg_settings WHERE name=ANY(%s)",
                [names],
            ).fetchall()
        ),
        "indexes": pg.execute(
            "SELECT indexdef FROM pg_indexes WHERE schemaname=%s ORDER BY indexname", [SCHEMA]
        ).fetchall(),
        "relations": pg.execute(
            """
            SELECT relname, relkind, reltuples::bigint, pg_relation_size(c.oid),
                   pg_indexes_size(c.oid), pg_total_relation_size(c.oid)
            FROM pg_class c JOIN pg_namespace ns ON ns.oid=c.relnamespace
            WHERE nspname=%s AND relkind='r' ORDER BY relname
        """,
            [SCHEMA],
        ).fetchall(),
        "wal_directory_bytes": pg.execute(
            "SELECT coalesce(sum(size),0) FROM pg_ls_waldir()"
        ).fetchone()[0],
    }


def worker(path, inject):
    plan = load_config(path)
    prepared = {}
    usage = defaultdict(int)
    phase_times = defaultdict(float)
    wal_at_precommit = 0
    precommit_at = None

    def timed(name):
        original = getattr(runner, name)

        def call(*args, **kwargs):
            start = time.perf_counter()
            try:
                return original(*args, **kwargs)
            finally:
                phase_times[name] += time.perf_counter() - start

        return patch.object(runner, name, call)

    def progress(kind, key, fields):
        nonlocal last_step
        if kind == "step_prepared":
            prepared[key] = fields
            memory, spill = db.execute(
                "SELECT coalesce(sum(memory_usage_bytes),0), coalesce(sum(temporary_storage_bytes),0) FROM duckdb_memory()"
            ).fetchone()
            usage["duckdb_memory_sample"] = max(usage["duckdb_memory_sample"], memory)
            usage["duckdb_spill_sample"] = max(usage["duckdb_spill_sample"], spill)
            last_step = time.perf_counter()

    def precommit():
        nonlocal wal_at_precommit, precommit_at
        wal_at_precommit = file_peaks(path.parent)["wal"]
        precommit_at = time.perf_counter()
        if inject:
            raise RuntimeError(INJECTED)

    last_step = None
    start = time.perf_counter()
    with writer(plan, native_import=bool(runner.native_keys(plan))) as db:
        initialize(db)
        with ExitStack() as stack:
            for name in (
                "extract",
                "extract_native",
                "preload_native",
                "apply_changes",
                "transform",
                "violations",
                "require_columns",
                "promote",
            ):
                if hasattr(runner, name):
                    stack.enter_context(timed(name))
            try:
                runner.run_locked(db, plan, uuid4().hex, progress=progress, before_commit=precommit)
                if inject:
                    raise AssertionError("benchmark fault did not prevent publication")
                failed = False
            except Exception as exc:
                if not inject or str(exc) != "pre_commit_failed":
                    raise
                failed = True
        finished = time.perf_counter()
    closed = time.perf_counter()
    emit(
        failed=failed,
        commit_or_abort_seconds=finished - precommit_at if precommit_at is not None else None,
        writer_close_seconds=closed - finished,
        wal_at_precommit_bytes=wal_at_precommit,
        seconds=closed - start,
        publish_after_last_quality_seconds=finished - last_step if last_step else None,
        phase_seconds=dict(phase_times),
        datasets=prepared,
        sampled_duckdb_bytes=dict(usage),
        peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        native_child_peak_rss_kib=resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss,
        cpu_seconds=time.process_time(),
        process_io_bytes=process_io(os.getpid()),
    )


def container_cpu(container):
    if container is None:
        return None
    result = subprocess.check_output(
        ["docker", "exec", container, "cat", "/sys/fs/cgroup/cpu.stat"], text=True, timeout=10
    )
    return int(dict(map(str.split, result.splitlines()))["usage_usec"])


def trial(pg, path, timeout, container, inject=False, implementation=None):
    root = path.parent
    log = root / "worker.log"
    counters, _ = postgres_sample(pg)
    before = system_sample()
    source_cpu = container_cpu(container)
    peaks = file_peaks(root)
    source_sessions = parallel_workers = 0
    memory = counter(CGROUP / "memory.current")
    start = time.monotonic()
    free_min = shutil.disk_usage(root).free
    env = {**os.environ, "TMPDIR": str(root)}
    if implementation is not None:
        env["PYTHONPATH"] = os.pathsep.join(
            filter(None, [str(implementation), env.get("PYTHONPATH")])
        )
    with log.open("w") as out:
        job = subprocess.Popen(
            [sys.executable, __file__, "--worker", str(path), *(["--inject"] if inject else [])],
            env=env,
            stdout=out,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
        try:
            while job.poll() is None:
                if time.monotonic() - start > timeout:
                    raise TimeoutError("ETL worker timed out")
                free_min = min(free_min, shutil.disk_usage(root).free)
                if free_min < RESERVE:
                    raise RuntimeError("disk reserve reached during ETL")
                sampled = file_peaks(root)
                peaks = {key: max(n, sampled[key]) for key, n in peaks.items()}
                _, (clients, parallel) = postgres_sample(pg)
                source_sessions = max(source_sessions, clients)
                parallel_workers = max(parallel_workers, parallel)
                current = counter(CGROUP / "memory.current")
                if current is not None:
                    memory = max(memory or 0, current)
                time.sleep(0.2)
            if job.returncode:
                log_text = log.read_text().strip()
                detail = json.loads(log_text).get("diagnostic") if log_text else None
                emit(
                    kind="failed_worker",
                    diagnostic=detail or "worker_error",
                    elapsed_s=time.monotonic() - start,
                    sampled_file_peak_bytes=peaks,
                    sampled_cgroup_memory_peak_bytes=memory,
                    sampled_disk_free_min_bytes=free_min,
                )
                raise RuntimeError(
                    f"ETL worker exited {job.returncode}: {detail or 'worker_error'}"
                )
        finally:
            if job.poll() is None:
                os.killpg(job.pid, signal.SIGKILL)
                job.wait()
    result = json.loads(log.read_text())
    after, _ = postgres_sample(pg)
    source_cpu_after = container_cpu(container)
    final_sizes = file_peaks(root)
    return {
        **result,
        "source_container_cpu_seconds": (
            (source_cpu_after - source_cpu) / 1e6 if source_cpu is not None else None
        ),
        "sampled_disk_free_min_bytes": min(free_min, shutil.disk_usage(root).free),
        "main_file_bytes": (root / "out.duckdb").stat().st_size,
        "sampled_file_peak_bytes": {key: max(n, final_sizes[key]) for key, n in peaks.items()},
        "sampled_cgroup_memory_peak_bytes": memory,
        "cgroup_delta": delta(before, system_sample()),
        "source_stat_database_delta": delta(counters, after),
        "sampled_source_connections": source_sessions,
        "sampled_source_parallel_workers": parallel_workers,
    }


def native_db(path, budgets):
    return duckdb.connect(
        str(path),
        read_only=True,
        config={
            "threads": str(budgets.threads),
            "memory_limit": f"{budgets.memory}MiB",
            "max_temp_directory_size": f"{budgets.spill}MiB",
            "TimeZone": "UTC",
        },
    )


def digest(rows):
    encoded = json.dumps(rows, default=str, separators=(",", ":"))
    return hashlib.sha256(encoded.encode()).hexdigest()


def publication(path, budgets):
    with native_db(path, budgets) as db:
        return {
            "rows": db.execute("SELECT count(*) FROM raw.events").fetchone()[0],
            "gold_sha256": digest(db.execute("SELECT * FROM gold.daily" + ORDER).fetchall()),
            "receipts": db.execute("SELECT count(*) FROM ops.publication_receipts").fetchone()[0],
            "run": db.execute("SELECT run_id FROM ops.publications WHERE layer='gold'").fetchone()[
                0
            ],
            "checkpoint": db.execute(
                "SELECT watermark, run_id, source_id FROM ops.checkpoints"
            ).fetchall(),
        }


def analytical(
    path,
    source,
    budgets,
    n,
    case,
    repetition,
    timed_samples,
    *,
    compare_plans=False,
    reference=None,
):
    with psycopg.connect(source, autocommit=True) as pg, native_db(path, budgets) as db:
        pg.execute("SET default_transaction_read_only=on")
        pg.execute("SET TIME ZONE 'UTC'")
        pg.execute("SELECT set_config('statement_timeout', %s, false)", [f"{budgets.timeout}s"])
        pg.execute("SET work_mem='32MB'")
        pg.execute("SET max_parallel_workers_per_gather=0")
        pg.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(SCHEMA)))
        sample_ids = sorted({1, 17, 23, n, max(1, n - 1)})
        fields = ", ".join(RELATIONS["events"])
        # These rows exercise NULL payloads and decimals, UUID projections and timestamps.
        pg_sample = pg.execute(
            f"SELECT {fields} FROM events WHERE event_no=ANY(%s) ORDER BY event_no",
            [sample_ids],
        ).fetchall()
        db_sample = db.execute(
            f"SELECT {fields} FROM raw.events WHERE event_no=ANY(?) ORDER BY event_no",
            [sample_ids],
        ).fetchall()
        if pg_sample != db_sample or len(pg_sample) != len(sample_ids):
            raise AssertionError("source and Raw sample mismatch")
        raw = ", ".join(f"{name} AS (SELECT * FROM raw.{name})" for name in RELATIONS)
        silver = (ASSETS / "silver.sql").read_text().strip()
        for name, query in QUERIES.items():
            if not timed_samples and name not in {"count", "joined_daily"}:
                continue
            results = {}
            count = (budgets.query_repetitions or budgets.repetitions) if timed_samples else 1
            for engine, db_conn, text in (
                ("postgres", pg, f"WITH enriched AS ({silver}) " + query),
                ("duckdb", db, f"WITH {raw}, enriched AS ({silver}) " + query),
            ):
                if (
                    engine == "postgres"
                    and not timed_samples
                    and reference is not None
                    and name in reference
                ):
                    results[engine] = reference[name]
                    continue
                timings = []
                rows = None
                for _ in range(count):
                    start = time.perf_counter()
                    obtained = db_conn.execute(text).fetchall()
                    timings.append(time.perf_counter() - start)
                    if rows is not None and obtained != rows:
                        raise AssertionError(f"nonrepeatable analytical result: {name}/{engine}")
                    rows = obtained
                results[engine] = rows
                if engine == "postgres" and reference is not None:
                    if name in reference and rows != reference[name]:
                        raise AssertionError(f"fixture changed during paired run: {name}")
                    reference[name] = rows
                if timed_samples:
                    emit(
                        kind="query",
                        case=case,
                        repetition=repetition,
                        query=name,
                        engine=engine,
                        samples_s=timings,
                        min_s=min(timings),
                        median_s=median(timings),
                        max_s=max(timings),
                        cache="first uncontrolled, subsequent same-session repeats",
                        result_rows=len(rows),
                        result_sha256=digest(rows),
                    )
            if results["postgres"] != results["duckdb"]:
                raise AssertionError(f"PostgreSQL/DuckDB mismatch: {name}")
            if compare_plans:
                profile_query(pg, db, raw, silver, name, query, results)
            if name == "count" and results["postgres"] != [(n,)]:
                raise AssertionError("physical source row count mismatch")
            if name == "joined_daily":
                start = time.perf_counter()
                gold = db.execute("SELECT * FROM gold.daily" + ORDER).fetchall()
                seconds = time.perf_counter() - start
                if gold != results["postgres"] or sum(row[4] for row in gold) != n:
                    raise AssertionError("published Gold mismatch or join loss")
                emit(
                    kind="verified",
                    case=case,
                    repetition=repetition,
                    rows=n,
                    groups=len(gold),
                    gold_sha256=digest(gold),
                    precomputed_gold_seconds=seconds,
                )
                if (timed_samples or budgets.baseline_source) and budgets.fdw_mount is not None:
                    fdw_query(path, gold, budgets, repetition)


def profile_query(pg, db, raw, silver, name, query, results):
    postgres_sql = f"WITH enriched AS ({silver}) " + query
    constrained = pg.execute("EXPLAIN (FORMAT JSON) " + postgres_sql).fetchone()[0]
    try:
        pg.execute("SET max_parallel_workers_per_gather = 3")
        pg.execute("SET work_mem = '64MB'")
        start = time.perf_counter()
        result = pg.execute(postgres_sql).fetchall()
        elapsed = time.perf_counter() - start
        parallel = pg.execute(
            "EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, FORMAT JSON) " + postgres_sql
        ).fetchone()[0]
    finally:
        pg.execute("SET max_parallel_workers_per_gather = 0")
        pg.execute("SET work_mem = '32MB'")
    if result != results["postgres"]:
        raise AssertionError(f"parallel PostgreSQL result mismatch: {name}")
    emit(
        kind="postgres_parallel",
        query=name,
        seconds=elapsed,
        max_parallel_workers_per_gather=3,
        work_mem_mib=64,
        constrained_plan=constrained,
        parallel_plan=parallel,
        result_sha256=digest(result),
    )
    if name != "joined_daily":
        return

    # Group each exact business key once, including a possible NULL key. The
    # second pass counts non-NULL keys and preserves SQL SUM null semantics.
    rewrite = (
        f"""
        WITH {raw}, enriched AS ({silver}),
        per_business AS (
            SELECT event_day, segment, channel, status, business_key,
                   count(*) AS events, sum(amount) AS amount, sum(length(payload)) AS payload_chars
            FROM enriched GROUP BY event_day, segment, channel, status, business_key
        )
        SELECT event_day, segment, channel, status, CAST(sum(events) AS BIGINT) AS events,
               count(business_key) AS businesses, sum(amount) AS amount,
               CAST(sum(payload_chars) AS BIGINT) AS payload_chars
        FROM per_business GROUP BY event_day, segment, channel, status
    """
        + ORDER
    )
    reference = f"WITH {raw}, enriched AS ({silver}) " + query
    original_plan = db.execute("EXPLAIN (FORMAT JSON) " + reference).fetchall()
    rewrite_plan = db.execute("EXPLAIN (FORMAT JSON) " + rewrite).fetchall()
    started = time.perf_counter()
    try:
        rewritten = db.execute(rewrite).fetchall()
    except duckdb.OutOfMemoryException:
        emit(
            kind="preaggregation_failed",
            seconds=time.perf_counter() - started,
            diagnostic="duckdb_memory_or_spill_limit",
            original_plan=original_plan,
            rewrite_plan=rewrite_plan,
        )
        return
    elapsed = time.perf_counter() - started
    if rewritten != results["duckdb"]:
        raise AssertionError("exact preaggregation result mismatch")
    emit(
        kind="preaggregation",
        seconds=elapsed,
        result_sha256=digest(rewritten),
        original_plan=original_plan,
        rewrite_plan=rewrite_plan,
    )


def fdw_query(path, expected, budgets, repetition):
    dsn = os.environ["DUCKBRIDGE_TEST_FDW_DSN"]
    params = conninfo_to_dict(dsn)
    if params.get("host") != "127.0.0.1" or params.keys() & {"hostaddr", "service"}:
        raise ValueError("FDW must use the separate loopback synthetic fixture")
    with psycopg.connect(make_conninfo(dsn, hostaddr="127.0.0.1")) as pg:
        pg.execute("CREATE EXTENSION IF NOT EXISTS duckdb_fdw VERSION '2.0.2'")
        if pg.execute("""
            SELECT extversion, duckdb_fdw_runtime_fingerprint()->>'duckdb_version'
            FROM pg_extension WHERE extname='duckdb_fdw'
        """).fetchone() != ("2.0.2", "v2.0.1"):
            raise ValueError("unexpected duckdb_fdw or libduckdb version")
        pg.execute("SELECT set_config('statement_timeout', %s, false)", [f"{budgets.timeout}s"])
        pg.execute("SET duckdb_fdw.keep_connection=off")
        path.chmod(0o644)
        path.parent.chmod(0o755)
        mounted = budgets.fdw_mount / path.relative_to(budgets.scratch)
        pg.execute(
            sql.SQL("""
            CREATE SERVER large_scale_bench FOREIGN DATA WRAPPER duckdb_fdw
            OPTIONS (database {}, force_readonly 'true')
        """).format(sql.Literal(str(mounted)))
        )
        fields = ", ".join(
            f"{name} {kind.replace('VARCHAR', 'text')}" for name, kind in GOLD.items()
        )
        pg.execute(f"""
            CREATE FOREIGN TABLE public.large_scale_daily ({fields})
            SERVER large_scale_bench OPTIONS ("table" 'gold.daily')
        """)
        if pg.execute("""
            SELECT relkind, pg_relation_filenode(oid)
            FROM pg_class WHERE oid='public.large_scale_daily'::regclass
        """).fetchone() != ("f", None):
            raise AssertionError("FDW catalog contains a physical relation")
        samples = []
        for _ in range(budgets.query_repetitions or budgets.repetitions):
            started = time.perf_counter()
            rows = pg.execute("SELECT * FROM public.large_scale_daily" + ORDER).fetchall()
            samples.append(time.perf_counter() - started)
            if rows != expected:
                raise AssertionError("FDW returned different Gold results")
        pg.rollback()
    emit(
        kind="serving",
        repetition=repetition,
        samples_s=samples,
        median_s=median(samples),
        min_s=min(samples),
        max_s=max(samples),
        result_sha256=digest(expected),
    )


def mutate(pg, n, impacted, recent, batch, scratch):
    updates = impacted // 2
    inserts = impacted - updates
    changed = pg.execute("SELECT clock_timestamp()").fetchone()[0] - timedelta(milliseconds=1)
    # Updated rows stay in their original mutable partition.
    pg.execute(
        "UPDATE events SET changed_at=%s, amount=coalesce(amount,0)+1 WHERE event_no>%s",
        [changed, n - updates],
    )
    seed(pg, n + 1, n + inserts, batch, n, recent, changed, scratch)
    return inserts


def restore(pg, n, impacted, recent):
    pg.execute("DELETE FROM events WHERE event_no>%s", [n])
    pg.execute(
        """
        UPDATE events SET changed_at=%s, amount=CASE WHEN event_no %% 17 <> 0
             THEN (event_no %% 100000) * 0.13 END WHERE event_no>%s
    """,
        [recent, n - impacted // 2],
    )
    pg.execute("VACUUM (ANALYZE) events")


def report_trial(pg, path, args, case, repetition, *, inject=False, implementation=None):
    try:
        result = trial(pg, path, args.timeout, args.postgres_container, inject, implementation)
        rows = result["datasets"]["events"]["streamed_count"]
        emit(
            kind="etl",
            cache="uncontrolled; fresh or change-bootstrap target",
            case=case,
            repetition=repetition,
            expected_failure=inject,
            rows_per_second=rows / result["seconds"],
            **result,
        )
        return rows
    except Exception as exc:
        emit(kind="failure", case=case, repetition=repetition, error_class=type(exc).__name__)
        raise


def execute(pg, args, rows, extension, source):
    started = time.perf_counter()
    recent = fixture(
        pg, rows, args.batch, args.scratch, omit_change_indexes=args.omit_change_indexes
    )
    emit(
        kind="source",
        generation_seconds=time.perf_counter() - started,
        mutable_anchor=recent,
        requested_rows=rows,
        change_indexes=not args.omit_change_indexes,
        disk_free_after_seed_bytes=shutil.disk_usage(args.scratch).free,
        **source_manifest(pg),
    )
    # Paired mode never mutates the private fixture. Reuse its exact reference
    # outside the explicitly timed PostgreSQL samples.
    reference = {} if args.baseline_source else None
    for rep in range(1, args.repetitions + 1):
        implementations = (
            [("baseline_", args.baseline_source), ("optimized_", None)]
            if args.baseline_source
            else [("", None)]
        )
        if rep % 2 == 0:
            implementations.reverse()
        for engine in args.engines if rep % 2 else list(reversed(args.engines)):
            for prefix, implementation in implementations:
                case = f"{prefix}full_{engine}"
                profile = rep == 1 and prefix == "optimized_" and engine == args.engines[0]
                with TemporaryDirectory(dir=args.scratch) as folder:
                    path = write_plan(Path(folder), engine, "full", args, extension)
                    if (
                        report_trial(pg, path, args, case, rep, implementation=implementation)
                        != rows
                    ):
                        raise AssertionError("full refresh extraction count mismatch")
                    analytical(
                        path.parent / "out.duckdb",
                        source,
                        args,
                        rows,
                        case,
                        rep,
                        timed_samples=profile
                        if args.baseline_source
                        else engine == args.engines[0],
                        compare_plans=profile,
                        reference=reference,
                    )
        if args.full_only:
            continue
        for strategy, ppm in (
            ("incremental", 1000),
            ("incremental", 10000),
            ("incremental", 50000),
            ("static_mutable", 10000),
        ):
            case = f"{strategy}_{ppm}ppm"
            impacted = max(1, rows * ppm // 1_000_000)
            with TemporaryDirectory(dir=args.scratch) as folder:
                path = write_plan(Path(folder), "psycopg", strategy, args, None)
                target = path.parent / "out.duckdb"
                if report_trial(pg, path, args, f"{case}_bootstrap", rep) != rows:
                    raise AssertionError("change strategy bootstrap count mismatch")
                if case == "incremental_1000ppm" and rep == 1:
                    baseline = publication(target, args)
                try:
                    inserted = mutate(pg, rows, impacted, recent, args.batch, args.scratch)
                    if case == "incremental_1000ppm" and rep == 1:
                        report_trial(pg, path, args, f"{case}_rollback", rep, inject=True)
                        if publication(target, args) != baseline:
                            raise AssertionError(
                                "failed transaction altered checkpoint or publication"
                            )
                        emit(kind="rollback_verified", case=case, repetition=rep)
                    streamed = report_trial(pg, path, args, case, rep)
                    expected = impacted if strategy == "incremental" else rows // 20 + inserted
                    if streamed != expected:
                        raise AssertionError(f"unexpected change window row count: {strategy}")
                    analytical(
                        target, source, args, rows + inserted, case, rep, timed_samples=False
                    )
                finally:
                    restore(pg, rows, impacted, recent)
    emit(kind="source_final", **source_manifest(pg))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--millions", type=int, choices=SCALES, default=1)
    parser.add_argument("--scratch", type=Path)
    parser.add_argument("--assess-only", action="store_true")
    parser.add_argument("--repetitions", type=int, default=3)
    parser.add_argument("--query-repetitions", type=int, help="samples per published trial")
    parser.add_argument("--threads", type=int, default=2)
    parser.add_argument("--memory", type=int, default=1024)
    parser.add_argument("--spill", type=int, default=1024)
    parser.add_argument("--timeout", type=int, default=900)
    parser.add_argument("--batch", type=int, default=50_000)
    parser.add_argument("--engines", choices=ENGINES, nargs="+", default=list(ENGINES))
    parser.add_argument("--extension", type=Path)
    parser.add_argument("--fdw-mount", type=Path)
    parser.add_argument("--postgres-container")
    parser.add_argument("--full-only", action="store_true")
    parser.add_argument(
        "--baseline-source", type=Path, help="baseline src directory for paired trials"
    )
    parser.add_argument("--measured-envelope", action="store_true")
    parser.add_argument("--omit-change-indexes", action="store_true")
    parser.add_argument("--worker", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--inject", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.worker:
        try:
            worker(args.worker, args.inject)
        except RunError as exc:
            emit(kind="worker_failure", diagnostic=str(exc))
            raise SystemExit(1) from None
        return
    if min(args.repetitions, args.threads, args.timeout, args.batch) < 1 or args.timeout > 3600:
        parser.error("positive budgets required, with timeout at most 3600 seconds")
    if args.query_repetitions is not None and args.query_repetitions < 1:
        parser.error("query repetitions must be positive")
    if args.batch > 100_000 or args.threads > 64:
        parser.error("use at most 100000 rows per source batch and 64 DuckDB threads")
    if not 128 <= args.memory <= 1_048_576 or not 1 <= args.spill <= 1_048_576:
        parser.error("memory must be at least 128 MiB and spill must be positive")
    if not args.full_only and (
        args.measured_envelope or args.omit_change_indexes or args.baseline_source
    ):
        parser.error(
            "paired trials, the measured envelope and reduced index layout require --full-only"
        )
    args.scratch = (args.scratch or Path.cwd()).resolve(strict=True)
    if args.baseline_source:
        args.baseline_source = args.baseline_source.resolve(strict=True)
    rows = args.millions * 1_000_000
    capacity = assess(
        args.scratch,
        rows,
        args.spill,
        args.memory,
        args.timeout,
        measured_envelope=args.measured_envelope,
        lean_heap=args.omit_change_indexes,
    )
    emit(kind="environment", requested_rows=rows, duckdb=duckdb.__version__, **capacity)
    if args.assess_only:
        return
    if capacity["disk_planning_max_rows"] < rows or not capacity["memory_budget_ok"]:
        parser.error("requested scale exceeds disk or memory planning limits")
    source = os.environ[SOURCE]
    params = conninfo_to_dict(source)
    if (
        params.get("host") != "127.0.0.1"
        or params.get("dbname") != "duckbridge_synthetic"
        or params.get("user") != "duckbridge_reader"
        or params.keys() & {"hostaddr", "service"}
    ):
        parser.error("requires an isolated Compose fixture and its read-only synthetic login")
    source = make_conninfo(source, hostaddr="127.0.0.1")
    os.environ[SOURCE] = source
    if any(engine != "psycopg" for engine in args.engines) and args.extension is None:
        parser.error("native engines require a pinned local qualification extension")
    extension = args.extension.resolve(strict=True) if args.extension else None
    if extension:
        with extension.open("rb") as stream:
            emit(kind="extension", sha256=hashlib.file_digest(stream, "sha256").hexdigest())
    owner = make_conninfo(source, user="postgres", password=os.environ["DUCKBRIDGE_ADMIN_PASSWORD"])
    with psycopg.connect(owner, autocommit=True) as pg:
        pg.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(SCHEMA)))
        try:
            with disk_watch(args.scratch):
                execute(pg, args, rows, extension, source)
        except Exception as exc:
            emit(kind="failure", case="run", error_class=type(exc).__name__)
            raise
        finally:
            pg.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(SCHEMA)))


if __name__ == "__main__":
    main()
