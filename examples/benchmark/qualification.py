"""Repeatable end-to-end synthetic qualification using the real runner."""

import argparse
import hashlib
import json
import os
import resource
import statistics
import subprocess
import sys
import time
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import psycopg
import yaml
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from duckbridge.config import load_config
from duckbridge.runner import native_keys, run_locked
from duckbridge.storage import initialize, writer

FACT = [
    ("id", "BIGINT"),
    ("customer", "INTEGER"),
    ("day", "DATE"),
    ("amount", "DECIMAL(12,2)"),
    ("note", "VARCHAR"),
]
DIM = [("customer", "INTEGER"), ("bucket", "INTEGER")]
GOLD = [
    ("bucket", "INTEGER"),
    ("records", "BIGINT"),
    ("customers", "BIGINT"),
    ("amount", "DECIMAL(38,2)"),
    ("note_chars", "BIGINT"),
]


def columns(spec):
    return [{"source": name, "target": name, "type": kind} for name, kind in spec]


def provision(pg, rows, reader):
    # Two real source relations at 1M. At larger scales the fixture can use
    # deterministic generated facts without claiming physical-source I/O.
    projection = """
        SELECT i AS id, (CASE WHEN i%10<8 THEN 1+i%101 ELSE 1+i%50000 END)::int AS customer,
            date '2024-01-01'+(i%90)::int AS day,
            (CASE WHEN i%19<>0 THEN i%100000 * 0.13 END)::numeric(12,2) AS amount,
            CASE WHEN i%23<>0 THEN repeat('café', (1+i%21)::int) END AS note
        FROM (
            SELECT (a * 10000 + b)::bigint AS i
            FROM generate_series(0, {a}) a CROSS JOIN generate_series(1,10000) b
        ) synthetic
    """.format(a=rows // 10000 - 1)
    pg.execute(
        ("CREATE TABLE qual.facts AS " if reader == "table" else "CREATE VIEW qual.facts AS ")
        + projection
    )
    pg.execute(
        "CREATE TABLE qual.dim AS SELECT i AS customer, i%29 AS bucket FROM generate_series(1,50000) i"
    )
    pg.execute(
        "GRANT USAGE ON SCHEMA qual TO duckbridge_reader; GRANT SELECT ON ALL TABLES IN SCHEMA qual TO duckbridge_reader"
    )
    if reader == "table":
        pg.execute("ANALYZE qual.facts")
    pg.execute("ANALYZE qual.dim")


def config(root, method, extension, batch, memory, spill):
    data = {
        "version": 1,
        "workspace": {"path": "out.duckdb", "threads": 2, "memory_mb": memory, "spill_mb": spill},
        "sources": [
            {
                "id": "src",
                "dsn_env": "DUCKBRIDGE_SYNTHETIC_DSN",
                "batch_size": 4096,
                "extraction_timeout_s": 900,
                "statement_timeout_s": 300,
            }
        ],
        "datasets": [],
    }
    if method != "psycopg":
        data["postgres_extension"] = {
            "path": str(extension),
            "sha256": hashlib.sha256(extension.read_bytes()).hexdigest(),
            "allow_unsigned_local_build": True,
        }
    for name, types in (("facts", FACT), ("dim", DIM)):
        extract = {
            "connection": "src",
            "schema_name": "qual",
            "table": name,
            "engine": method,
            "count_mode": "EXACT",
        }
        if method == "postgres_query":
            filename = f"remote_{name}.sql"
            extract["remote_sql"] = filename
            (root / filename).write_text(
                f"SELECT {', '.join(col for col, _ in types)} FROM qual.{name}"
            )
        data["datasets"].append(
            {
                "id": name,
                "layer": "raw",
                "table": name,
                "extract": extract,
                "columns": columns(types),
            }
        )
    project = {
        "id": "projected",
        "layer": "silver",
        "table": "projected",
        "depends_on": ["facts"],
        "sql": "projection.sql",
        "columns": columns(FACT),
    }
    if batch:
        project.update(
            transform_strategy="DATE_BATCH",
            date_batch={"relation": "facts", "date_column": "day", "batch_days": 15},
        )
    (root / "projection.sql").write_text(
        "SELECT id,customer,day,amount,note FROM facts"
        + (" WHERE {{batch_filter}}" if batch else "")
    )
    (root / "gold.sql").write_text("""
        SELECT bucket, count(*) AS records, count(DISTINCT p.customer) AS customers,
               sum(amount) AS amount, sum(length(note)) AS note_chars
        FROM projected p JOIN dim d ON p.customer=d.customer GROUP BY bucket
    """)
    data["datasets"].extend(
        [
            project,
            {
                "id": "result",
                "layer": "gold",
                "table": "result",
                "depends_on": ["projected", "dim"],
                "sql": "gold.sql",
                "columns": columns(GOLD),
            },
        ]
    )
    path = root / "benchmark.yaml"
    path.write_text(yaml.safe_dump(data))
    return path


def run_child(path):
    plan = load_config(path)
    started = time.monotonic()
    observed = {}
    peak_memory = peak_spill = 0
    with writer(plan, native_import=bool(native_keys(plan))) as db:
        initialize(db)

        def progress(kind, key, fields):
            nonlocal peak_memory, peak_spill
            if kind == "step_prepared":
                observed[key + "_dataset_ms"] = fields["duration_ms"]
            if kind in ("step_prepared", "batch_prepared"):
                mem, spill = db.execute(
                    "SELECT sum(memory_usage_bytes),sum(temporary_storage_bytes) FROM duckdb_memory()"
                ).fetchall()[0]
                peak_memory = max(peak_memory, mem)
                peak_spill = max(peak_spill, spill)

        before_publication = None

        def precommit():
            nonlocal before_publication
            before_publication = time.monotonic()

        run_locked(db, plan, "benchmark", progress=progress, before_commit=precommit)
        committed = time.monotonic()
        exact = db.execute("SELECT * FROM gold.result ORDER BY bucket").fetchall()
        assert (
            sum(row[1] for row in exact)
            == db.execute("SELECT count(*) FROM raw.facts").fetchall()[0][0]
        )
    closed = time.monotonic()
    latencies = []
    with duckdb.connect(
        str(plan.path),
        read_only=True,
        config={
            "threads": str(plan.workspace.threads),
            "memory_limit": f"{plan.workspace.memory_mb}MiB",
            "max_temp_directory_size": f"{plan.workspace.spill_mb}MiB",
        },
    ) as reader:
        for _ in range(15):
            lookup = time.perf_counter()
            assert reader.execute("SELECT * FROM gold.result WHERE bucket=17").fetchall()
            latencies.append((time.perf_counter() - lookup) * 1000)
        baseline_start = time.perf_counter()
        standard = reader.execute(f"""
            WITH projected AS (SELECT * FROM silver.projected), dim AS (SELECT * FROM raw.dim)
            SELECT * FROM ({plan.queries["result", ""]}) ORDER BY bucket
        """).fetchall()
        assert standard == exact
        standard_ms = (time.perf_counter() - baseline_start) * 1000
        # Reduce the fixture's many-to-one join before grouping. Validate the
        # cardinality assumption before replacing COUNT(DISTINCT) with COUNT.
        assert reader.execute("""
            SELECT count(*) = count(DISTINCT customer) FROM raw.dim
        """).fetchall() == [(True,)]
        started_alt = time.perf_counter()
        alternative = reader.execute("""
            WITH per_customer AS (
                SELECT customer, count(*) AS records, sum(amount) AS amount,
                       sum(length(note)) AS note_chars
                FROM silver.projected GROUP BY customer
            )
            SELECT bucket, CAST(sum(records) AS BIGINT), count(*), sum(amount), CAST(sum(note_chars) AS BIGINT)
            FROM per_customer JOIN raw.dim USING (customer)
            GROUP BY bucket ORDER BY bucket
        """).fetchall()
        assert alternative == exact
        preaggregated_ms = (time.perf_counter() - started_alt) * 1000
    print(
        json.dumps(
            dict(
                observed,
                verified_standard_aggregation_ms=standard_ms,
                verified_preaggregation_ms=preaggregated_ms,
                native_gold_lookup_p50_ms=statistics.median(latencies),
                native_gold_lookup_p95_ms=max(latencies),
                duration_s=committed - started,
                commit_s=committed - before_publication,
                wall_with_close_s=closed - started,
                gold=hashlib.sha256(repr(exact).encode()).hexdigest(),
                groups=len(exact),
                memory_sample_bytes=peak_memory,
                spill_sample_bytes=peak_spill,
                rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                native_worker_rss_kib=resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss,
            )
        )
    )


def file_sizes(root):
    sizes = {"database": 0, "wal": 0, "scratch": 0, "spill": 0}
    for path in root.rglob("*"):
        if not path.is_file() or path.suffix not in (
            ".wal",
            ".duckdb",
            ".tmp",
            ".duckdb_extension",
        ):
            continue
        try:
            size = path.stat().st_size
        except FileNotFoundError:
            continue
        key = (
            "wal"
            if path.suffix == ".wal"
            else "database"
            if path == root / "out.duckdb"
            else "spill"
            if path.suffix == ".tmp"
            else "scratch"
        )
        sizes[key] += size
    return sizes


def pg_sample(pg):
    counters = pg.execute(
        "SELECT blks_read,blks_hit,temp_bytes FROM pg_stat_database WHERE datname=current_database()"
    ).fetchall()[0]
    clients, parallel_workers = pg.execute("""
        SELECT count(*) FILTER (WHERE backend_type='client backend'),
               count(*) FILTER (WHERE backend_type='parallel worker')
        FROM pg_stat_activity
        WHERE usename='duckbridge_reader' AND application_name='duckbridge_scale'
            AND datname=current_database()
    """).fetchall()[0]
    return counters, clients, parallel_workers


def container_cpu(container):
    if not container:
        return None
    status = subprocess.check_output(
        ["docker", "exec", container, "cat", "/sys/fs/cgroup/cpu.stat"], text=True
    )
    return int(dict(line.split() for line in status.splitlines())["usage_usec"])


def trial(pg, rows, root, path, container):
    env = {**os.environ, "TMPDIR": str(root)}
    env["DUCKBRIDGE_SYNTHETIC_DSN"] = make_conninfo(
        env["DUCKBRIDGE_SYNTHETIC_DSN"], application_name="duckbridge_scale"
    )
    cpu = container_cpu(container)
    peaks = file_sizes(root)
    source, connections, parallel_workers = pg_sample(pg)
    with subprocess.Popen(
        [sys.executable, __file__, "--child", str(path)], env=env, stdout=subprocess.PIPE, text=True
    ) as job:
        while job.poll() is None:
            for key, size in file_sizes(root).items():
                peaks[key] = max(peaks[key], size)
            _, active, workers = pg_sample(pg)
            connections = max(connections, active)
            parallel_workers = max(parallel_workers, workers)
            time.sleep(0.1)
        stdout, _ = job.communicate()
        if job.returncode:
            raise subprocess.CalledProcessError(job.returncode, job.args)
    result = json.loads(stdout)
    after, _, _ = pg_sample(pg)
    cpu_after = container_cpu(container)
    return {
        **result,
        "rows_per_second": rows / result["duration_s"],
        "sampled_file_bytes": peaks,
        "final_file_bytes": (root / "out.duckdb").stat().st_size,
        "source_client_connections_sampled": connections,
        "source_parallel_workers_sampled": parallel_workers,
        "source_container_cpu_s": None if cpu is None else (cpu_after - cpu) / 1e6,
        "source_database_delta": dict(
            zip(
                ("blocks_read", "blocks_hit", "temp_bytes"),
                (b - a for a, b in zip(source, after, strict=True)),
                strict=True,
            )
        ),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--rows", type=int, choices=[1_000_000, 10_000_000, 50_000_000], default=1_000_000
    )
    parser.add_argument("--extension", type=Path)
    parser.add_argument("--repetitions", type=int, default=2)
    parser.add_argument(
        "--methods",
        nargs="+",
        choices=["attach", "psycopg", "postgres_query"],
        default=["attach", "psycopg", "postgres_query"],
    )
    parser.add_argument("--source", choices=["table", "view"], default="table")
    parser.add_argument("--date-batch", action="store_true")
    parser.add_argument("--postgres-container")
    parser.add_argument("--memory", type=int, default=256)
    parser.add_argument("--spill", type=int, default=256)
    parser.add_argument("--child", type=Path, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.child:
        run_child(args.child)
        return
    source = os.environ["DUCKBRIDGE_SYNTHETIC_DSN"]
    params = conninfo_to_dict(source)
    if (
        params.get("host") != "127.0.0.1"
        or params.get("dbname") != "duckbridge_synthetic"
        or params.get("user") != "duckbridge_reader"
        or params.keys() & {"hostaddr", "service"}
    ):
        parser.error("requires isolated synthetic fixture")
    if any(method != "psycopg" for method in args.methods) and not args.extension:
        parser.error("native methods require a local qualification extension")
    reference = None
    with psycopg.connect(
        make_conninfo(source, user="postgres", password=os.environ["DUCKBRIDGE_ADMIN_PASSWORD"]),
        autocommit=True,
    ) as pg:
        pg.execute("CREATE SCHEMA qual")
        try:
            provision(pg, args.rows, args.source)
            print(
                json.dumps(
                    {
                        "rows": args.rows,
                        "source": args.source,
                        "source_fact_bytes": pg.execute(
                            "SELECT pg_total_relation_size('qual.facts')"
                        ).fetchall()[0][0],
                    }
                ),
                flush=True,
            )
            for rep in range(args.repetitions):
                methods = args.methods if rep % 2 == 0 else args.methods[::-1]
                candidates = [(method, False) for method in methods]
                if args.date_batch:
                    candidates.append((args.methods[0], True))
                for method, batch in candidates:
                    with TemporaryDirectory(prefix="duckbridge-scale-") as work:
                        root = Path(work)
                        path = config(root, method, args.extension, batch, args.memory, args.spill)
                        observed = trial(pg, args.rows, root, path, args.postgres_container)
                    reference = reference or observed["gold"]
                    assert observed["gold"] == reference
                    print(
                        json.dumps(
                            {
                                **observed,
                                "rows": args.rows,
                                "method": method,
                                "date_batch": batch,
                                "repetition": rep + 1,
                                "cache": "uncontrolled, fresh target",
                            }
                        ),
                        flush=True,
                    )
        finally:
            pg.execute("DROP SCHEMA qual CASCADE")


if __name__ == "__main__":
    main()
