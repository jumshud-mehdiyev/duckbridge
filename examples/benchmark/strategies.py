"""Run the advanced strategies on disposable PostgreSQL data and measure actual executions."""

from __future__ import annotations

import argparse
import json
import os
import resource
import shutil
import subprocess
import sys
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import duckdb
import psycopg
import yaml
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from duckbridge.config import load_config
from duckbridge.runner import run

COLUMNS = [
    {"source": "id", "target": "id", "type": "BIGINT", "nullable": False},
    {"source": "reading", "target": "reading", "type": "DECIMAL(18,2)"},
    {"source": "observed", "target": "observed", "type": "TIMESTAMPTZ", "nullable": False},
    {"source": "day", "target": "day", "type": "DATE"},
    {"source": "note", "target": "note", "type": "VARCHAR"},
]


def size(path: Path) -> int:
    try:
        return path.stat().st_size
    except FileNotFoundError:
        return 0


def run_sample(path: Path, pg: psycopg.Connection, dsn: str) -> dict:
    plan = load_config(path)
    name = f"db_bench_{uuid4().hex}"
    env = {**os.environ, "DUCKBRIDGE_SYNTHETIC_DSN": make_conninfo(dsn, application_name=name)}
    wal = Path(f"{plan.path}.wal")
    spill = Path(f"{plan.path}.tmp")

    before = size(plan.path)
    peak_file = before
    peak_spill = peak_connections = 0
    with subprocess.Popen(
        [sys.executable, __file__, "--worker", str(path)],
        env=env,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    ) as child:
        try:
            deadline = time.monotonic() + 330
            while child.poll() is None:
                if time.monotonic() > deadline:
                    raise TimeoutError("benchmark worker exceeded its budget")
                row = pg.execute(
                    """
                    SELECT count(*) FROM pg_stat_activity WHERE application_name=%s
                    """,
                    [name],
                ).fetchone()
                assert row is not None
                peak_connections = max(peak_connections, row[0])
                peak_spill = max(peak_spill, sum(size(p) for p in spill.rglob("*") if p.is_file()))
                peak_file = max(peak_file, size(plan.path) + size(wal))
                time.sleep(0.005)
            stdout, stderr = child.communicate()
            if child.returncode:
                raise RuntimeError(stderr)
        finally:
            if child.poll() is None:
                child.kill()
                child.communicate(timeout=5)
    return {
        **json.loads(stdout),
        "duckdb_growth_bytes": size(plan.path) - before,
        "duckdb_and_wal_peak_bytes": max(peak_file, size(plan.path)),
        "peak_temp_bytes": peak_spill,
        "peak_pg_connections": peak_connections,
    }


def config_for(table: str, filename: str, start: str) -> dict:
    return {
        "version": 1,
        "workspace": {"path": filename, "threads": 2, "memory_mb": 256, "spill_mb": 256},
        "sources": [
            {
                "id": "bench",
                "dsn_env": "DUCKBRIDGE_SYNTHETIC_DSN",
                "batch_size": 4096,
                "extraction_timeout_s": 300,
            }
        ],
        "datasets": [
            {
                "id": "input_rows",
                "layer": "raw",
                "table": "samples",
                "columns": COLUMNS,
                "extract": {
                    "connection": "bench",
                    "schema_name": "synthetic",
                    "table": table,
                    "load_type": "INCREMENTAL",
                    "incremental": {"watermark": "observed", "keys": ["id"], "start_at": start},
                },
            }
        ],
    }


def verify(path: Path, n: int, *, transformation: bool = False) -> None:
    with duckdb.connect(
        str(path), read_only=True, config={"memory_limit": "256MiB", "threads": "1"}
    ) as db:
        assert db.execute("SELECT count(*) FROM raw.samples").fetchone() == (n,)
        if transformation:
            for lower in range(1, n + 1, 100_000):
                clause = f"WHERE id BETWEEN {lower} AND {min(lower + 99999, n)}"
                raw = f"SELECT id,reading,day,note FROM raw.samples {clause}"
                silver = f"SELECT id,reading,day,note FROM silver.samples {clause}"
                assert db.execute(f"""
                    SELECT count(*) FROM (({raw} EXCEPT ALL {silver}) UNION ALL ({silver} EXCEPT ALL {raw}))
                    """).fetchone() == (0,)


def benchmark(pg: psycopg.Connection, dsn: str, directory: Path, n: int) -> None:
    table = f"strategy_bench_{uuid4().hex}"
    relation = sql.Identifier("synthetic", table)
    pg.execute(
        sql.SQL("""
        CREATE TABLE {} (
            id bigint NOT NULL, reading numeric(18,2), observed timestamptz NOT NULL,
            day date, note text
        )
        """).format(relation)
    )
    try:
        pg.execute(
            sql.SQL("""
            INSERT INTO {}
            SELECT i, (i * 123.47)::numeric(18,2),
                   CASE WHEN i > %s THEN now()-interval '1 hour' ELSE now()-interval '2 days' END,
                   date '2025-01-01' + ((i-1)*28/%s)::integer,
                   CASE WHEN i%%7=0 THEN NULL ELSE left(repeat(md5(i::text), 3), 1+i%%80) END
            FROM generate_series(1,%s) AS i
            """).format(relation),
            [n - n // 100, n, n],
        )
        pg.execute(sql.SQL("GRANT SELECT ON {} TO duckbridge_reader").format(relation))
        pg.execute(sql.SQL("CREATE INDEX ON {} (observed, id)").format(relation))
        pg.execute(sql.SQL("ANALYZE {}").format(relation))
        start = (datetime.now(UTC) - timedelta(days=3)).isoformat()
        yaml_path = directory / "config.yaml"

        def sample(config: dict, label: str) -> None:
            yaml_path.write_text(yaml.safe_dump(config))
            report = run_sample(yaml_path, pg, dsn)
            verify(
                directory / config["workspace"]["path"],
                n,
                transformation=label.startswith("transform"),
            )
            print(json.dumps({"rows": n, "case": label, **report}), flush=True)

        incremental = config_for(table, f"incremental-{n}.duckdb", start)
        sample(incremental, "incremental_bootstrap")
        pg.execute(
            sql.SQL("UPDATE {} SET observed=now(), reading=reading+1 WHERE id>%s").format(relation),
            [n - n // 100],
        )
        sample(incremental, "incremental_upsert_1pct")

        static = config_for(table, f"static-{n}.duckdb", start)
        spec = static["datasets"][0]["extract"]
        spec.pop("incremental")
        spec.update(
            load_type="FULL_REFRESH",
            strategy="STATIC_MUTABLE",
            static_mutable={
                "keys": ["id"],
                "start_at": start,
                "partition_column": "observed",
                "mutable_days": 1,
            },
        )
        sample(static, "static_mutable_bootstrap")
        pg.execute(
            sql.SQL("UPDATE {} SET reading=reading+1 WHERE id>%s").format(relation), [n - n // 100]
        )
        sample(static, "static_mutable_refresh_1pct")

        output = {
            "id": "projected",
            "layer": "silver",
            "table": "samples",
            "depends_on": ["input_rows"],
            "sql": "projection.sql",
            "columns": [
                {"source": col["target"], "target": col["target"], "type": col["type"]}
                for col in COLUMNS
                if col["target"] != "observed"
            ],
        }
        # No source changes occur between these two rows of the experiment.
        incremental["datasets"].append(output)
        baseline = directory / incremental["workspace"]["path"]
        incremental["workspace"]["path"] = f"standard-{n}.duckdb"
        shutil.copyfile(baseline, directory / incremental["workspace"]["path"])
        query = "SELECT id, reading, day, note FROM input_rows"
        (directory / "projection.sql").write_text(query)
        sample(incremental, "transform_standard")
        output.update(
            transform_strategy="DATE_BATCH",
            date_batch={
                "relation": "input_rows",
                "date_column": "day",
                "batch_days": 7,
            },
        )
        (directory / "projection.sql").write_text(query + " WHERE {{batch_filter}}")
        incremental["workspace"]["path"] = f"batched-{n}.duckdb"
        shutil.copyfile(baseline, directory / incremental["workspace"]["path"])
        sample(incremental, "transform_date_batch")
    finally:
        pg.execute(sql.SQL("DROP TABLE {}").format(relation))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--rows", type=int, nargs="+", choices=[100_000, 1_000_000], default=[100_000, 1_000_000]
    )
    parser.add_argument("--worker", type=Path, help=argparse.SUPPRESS)
    args = parser.parse_args()
    dsn = os.environ["DUCKBRIDGE_SYNTHETIC_DSN"]
    settings = conninfo_to_dict(dsn)
    if (
        settings.get("host") != "127.0.0.1"
        or settings.get("dbname") != "duckbridge_synthetic"
        or (
            settings.get("user") != "duckbridge_reader" or settings.keys() & {"hostaddr", "service"}
        )
    ):
        parser.error("the isolated Compose fixture is required")
    if args.worker:
        start = time.monotonic()
        run_id = run(load_config(args.worker))
        print(
            json.dumps(
                {
                    "run_id": run_id,
                    "seconds": time.monotonic() - start,
                    "peak_rss_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                }
            )
        )
        return
    admin = make_conninfo(dsn, user="postgres", password=os.environ["DUCKBRIDGE_ADMIN_PASSWORD"])
    with TemporaryDirectory() as scratch, psycopg.connect(admin, autocommit=True) as pg:
        for n in args.rows:
            benchmark(pg, dsn, Path(scratch), n)


if __name__ == "__main__":
    main()
