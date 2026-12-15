"""Synthetic extraction timing through the real DuckBridge extractors."""

import argparse
import hashlib
import json
import os
import resource
import subprocess
import sys
import time
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
from psycopg.conninfo import conninfo_to_dict

from duckbridge.config import Column, Dataset, Extract, PostgresExtension, Source, Workspace
from duckbridge.extract import extract
from duckbridge.native_extract import extract_native, literal, prepare_extension

COLUMNS = [
    ("id", "BIGINT"),
    ("code", "INTEGER"),
    ("amount", "DECIMAL(18,2)"),
    ("occurred", "TIMESTAMP"),
    ("happened", "TIMESTAMPTZ"),
    ("note", "VARCHAR"),
]


def measure(
    method: str, rows: int, target: Path, extension_path: Path, allow_unsigned: bool
) -> None:
    workspace = Workspace(path=str(target), threads=1, memory_mb=256, spill_mb=256)
    source = Source(id="synthetic", dsn_env="DUCKBRIDGE_SYNTHETIC_DSN", extraction_timeout_s=1800)
    dataset = Dataset(
        id="sample",
        layer="raw",
        table="sample",
        extract=Extract(
            connection=source.id,
            schema_name="synth",
            table=f"selected_{rows}",
            engine=method,
            count_mode="NONE",
        ),
        columns=[Column(source=name, target=name, type=kind) for name, kind in COLUMNS],
    )
    columns = ", ".join(f"{name} {kind}" for name, kind in COLUMNS)
    projection = ", ".join(name for name, _ in COLUMNS)
    query = (
        f"SELECT {projection} FROM synth.input_{rows} WHERE id BETWEEN 1 AND {rows}"
        if method == "postgres_query"
        else None
    )
    start = time.monotonic()
    with (
        duckdb.connect(
            str(target),
            config={
                "threads": "1",
                "memory_limit": "256MiB",
                "max_temp_directory_size": "256MiB",
                "autoinstall_known_extensions": "false",
                "autoload_known_extensions": "false",
            },
        ) as db,
        TemporaryDirectory(dir=target.parent) as scratch,
    ):
        artifact = Path(scratch) / "candidate.duckdb"
        extract_started = time.monotonic()
        if method == "psycopg":
            db.execute(f"CREATE TEMP TABLE stage ({columns})")
            extract(db, "stage", dataset, source)
        else:
            with extension_path.open("rb") as stream:
                extension = PostgresExtension(
                    path=str(extension_path),
                    sha256=hashlib.file_digest(stream, "sha256").hexdigest(),
                    allow_unsigned_local_build=allow_unsigned,
                )
            extract_native(
                artifact,
                prepare_extension(extension, Path(scratch)),
                extension,
                workspace,
                dataset,
                source,
                query,
            )
            db.execute(f"ATTACH {literal(str(artifact))} AS imported (READ_ONLY)")
            db.execute("CREATE TEMP TABLE stage AS FROM imported.main.sample")
            db.execute("DETACH imported")
        extraction = time.monotonic() - extract_started
        db.begin()
        assert db.execute("""
            SELECT count(*), count(DISTINCT id), min(id), max(id), count(code) FROM stage
            """).fetchone() == (rows, rows, 1, rows, rows)
        assert [
            row[1].replace("TIMESTAMP WITH TIME ZONE", "TIMESTAMPTZ")
            for row in db.execute("DESCRIBE stage").fetchall()
        ] == [kind for _, kind in COLUMNS]
        db.execute("CREATE TABLE dataset AS FROM stage")
        db.commit()
    parent_rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    child_rss = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss
    print(
        json.dumps(
            {
                "rows": rows,
                "method": method,
                "extract_s": extraction,
                "total_s": time.monotonic() - start,
                "rows_per_second": rows / extraction,
                "peak_parent_rss_kib": parent_rss,
                "peak_native_worker_rss_kib": child_rss,
            }
        )
    )


def assert_equal(reference: Path, sample: Path, rows: int) -> None:
    with duckdb.connect(config={"threads": "1", "memory_limit": "256MiB"}) as db:
        db.execute(f"ATTACH {literal(str(reference))} AS reference (READ_ONLY)")
        db.execute(f"ATTACH {literal(str(sample))} AS sample (READ_ONLY)")
        for lower in range(1, rows + 1, 100_000):
            clause = f"WHERE id BETWEEN {lower} AND {min(lower + 99_999, rows)}"
            a = f"FROM reference.main.dataset {clause}"
            b = f"FROM sample.main.dataset {clause}"
            result = db.execute(f"""
                SELECT count(*) FROM (({a} EXCEPT ALL {b}) UNION ALL ({b} EXCEPT ALL {a}))
                """).fetchone()
            assert result == (0,), (lower, result)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--extension", type=Path, required=True)
    parser.add_argument("--allow-unsigned-local-build", action="store_true")
    parser.add_argument("--repetitions", type=int, default=3)
    parser.add_argument(
        "--rows", nargs="+", type=int, choices=(100_000, 1_000_000), default=(100_000, 1_000_000)
    )
    parser.add_argument(
        "--worker", nargs=3, metavar=("ENGINE", "ROWS", "TARGET"), help=argparse.SUPPRESS
    )
    args = parser.parse_args()
    dsn = conninfo_to_dict(os.environ.get("DUCKBRIDGE_SYNTHETIC_DSN", ""))
    if (
        dsn.get("host") != "127.0.0.1"
        or "hostaddr" in dsn
        or "service" in dsn
        or dsn.get("dbname") != "duckbridge_synthetic"
        or dsn.get("user") != "duckbridge_reader"
    ):
        parser.error("benchmark requires the isolated loopback Docker Compose fixture")
    if args.worker:
        method, rows, target = args.worker
        measure(method, int(rows), Path(target), args.extension, args.allow_unsigned_local_build)
        return
    if args.repetitions < 1:
        parser.error("repetitions must be positive")
    options = ["--extension", str(args.extension.resolve())]
    if args.allow_unsigned_local_build:
        options.append("--allow-unsigned-local-build")
    with TemporaryDirectory(prefix="duckbridge-benchmark-") as scratch:
        for rows in args.rows:
            reference = Path(scratch) / f"reference-{rows}.duckdb"
            for rep in range(args.repetitions):
                methods = (
                    ["postgres_query", "attach", "psycopg"]
                    if rep % 2
                    else ["psycopg", "attach", "postgres_query"]
                )
                for method in methods:
                    target = (
                        reference
                        if rep == 0 and method == "psycopg"
                        else (Path(scratch) / "trial.duckdb")
                    )
                    result = subprocess.run(
                        [
                            sys.executable,
                            __file__,
                            *options,
                            "--worker",
                            method,
                            str(rows),
                            str(target),
                        ],
                        capture_output=True,
                        text=True,
                        check=True,
                        timeout=1850,
                    )
                    if target != reference:
                        assert_equal(reference, target, rows)
                        target.unlink()
                    print(
                        json.dumps({**json.loads(result.stdout), "repetition": rep + 1}), flush=True
                    )


if __name__ == "__main__":
    main()
