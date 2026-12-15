from __future__ import annotations

import os
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import duckdb
import psycopg
import pytest
import yaml
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from duckbridge.config import ConfigError, load_config
from duckbridge.runner import run
from duckbridge.storage import RunError, history


@pytest.fixture
def source() -> Iterator[tuple[psycopg.Connection, sql.Identifier, str]]:
    dsn = os.getenv("DUCKBRIDGE_SYNTHETIC_DSN")
    password = os.getenv("DUCKBRIDGE_ADMIN_PASSWORD")
    if not dsn or not password:
        pytest.skip("isolated Compose owner required")
    fields = conninfo_to_dict(dsn)
    assert fields.get("host") == "127.0.0.1" and fields.get("dbname") == "duckbridge_synthetic"
    assert fields.get("user") == "duckbridge_reader" and not fields.keys() & {"hostaddr", "service"}
    name = f"strategy_{uuid4().hex}"
    relation = sql.Identifier("synthetic", name)
    with psycopg.connect(
        make_conninfo(dsn, user="postgres", password=password), autocommit=True
    ) as pg:
        pg.execute(
            sql.SQL("""
            CREATE TABLE {} (id bigint NOT NULL, value int, observed timestamptz NOT NULL, day date)
            """).format(relation)
        )
        try:
            pg.execute(sql.SQL("GRANT SELECT ON {} TO duckbridge_reader").format(relation))
            yield pg, relation, name
        finally:
            pg.execute(sql.SQL("DROP TABLE {}").format(relation))


def write_config(tmp_path: Path, table: str, **strategy: object) -> Path:
    config = {
        "version": 1,
        "workspace": {"path": "strategy.duckdb"},
        "sources": [{"id": "source", "dsn_env": "DUCKBRIDGE_SYNTHETIC_DSN", "batch_size": 2}],
        "datasets": [
            {
                "id": "source_data",
                "layer": "raw",
                "table": "data",
                "extract": {
                    "connection": "source",
                    "schema_name": "synthetic",
                    "table": table,
                    "count_mode": "EXACT",
                    **strategy,
                },
                "columns": [
                    {"source": "id", "target": "key", "type": "BIGINT", "nullable": False},
                    {"source": "value", "target": "value", "type": "INTEGER"},
                    {
                        "source": "observed",
                        "target": "observed",
                        "type": "TIMESTAMPTZ",
                        "nullable": False,
                    },
                    {"source": "day", "target": "day", "type": "DATE"},
                ],
            }
        ],
    }
    path = tmp_path / "config.yaml"
    path.write_text(yaml.safe_dump(config))
    return path


def snapshot(path: Path) -> tuple:
    with duckdb.connect(str(load_config(path).path), read_only=True) as db:
        return (
            db.execute("SELECT key,value FROM raw.data ORDER BY key").fetchall(),
            db.execute("SELECT watermark,run_id FROM ops.checkpoints").fetchone(),
            db.execute("SELECT count(*) FROM ops.publication_receipts").fetchone(),
        )


def changes(**options: object) -> dict:
    return {"keys": ["key"], "start_at": "2000-01-01T00:00:00Z", "lookback_days": 2, **options}


def test_incremental_upsert_rerun_late_overlap_and_checkpoint_rollback(
    source: tuple[psycopg.Connection, sql.Identifier, str],
    tmp_path: Path,
) -> None:
    pg, relation, name = source
    path = write_config(
        tmp_path, name, load_type="INCREMENTAL", incremental=changes(watermark="observed")
    )
    pg.execute(
        sql.SQL("""
        INSERT INTO {} VALUES (1, 10, now()-interval '1 day', NULL),
                              (2, 20, now()-interval '1 day', NULL)
        """).format(relation)
    )
    run(load_config(path))
    old = snapshot(path)
    assert old[0] == [(1, 10), (2, 20)]
    cursor = old[1][0]
    pg.execute(
        sql.SQL("UPDATE {} SET value=11,observed=%s WHERE id=1").format(relation),
        [cursor - timedelta(hours=1)],
    )
    pg.execute(sql.SQL("DELETE FROM {} WHERE id=2").format(relation))

    def fail() -> None:
        raise RuntimeError("synthetic failure")

    with pytest.raises(RunError, match="pre_commit_failed"):
        run(load_config(path), before_commit=fail)
    assert snapshot(path) == old
    run(load_config(path))
    assert snapshot(path)[0] == [(1, 11), (2, 20)]  # source hard delete is ignored
    run(load_config(path))
    assert snapshot(path)[0] == [(1, 11), (2, 20)]
    pg.execute(sql.SQL("INSERT INTO {} VALUES (1, 99, now(), NULL)").format(relation))
    before = snapshot(path)
    with pytest.raises(RunError, match="duplicate_change_key"):
        run(load_config(path))
    assert snapshot(path) == before


def test_incremental_append_replay_rejects_changed_key(source, tmp_path: Path) -> None:
    pg, relation, name = source
    path = write_config(
        tmp_path,
        name,
        load_type="INCREMENTAL",
        incremental=changes(watermark="observed", mode="append"),
    )
    pg.execute(sql.SQL("INSERT INTO {} VALUES (1, 10, now(), NULL)").format(relation))
    run(load_config(path))
    run(load_config(path))
    previous = snapshot(path)
    pg.execute(sql.SQL("UPDATE {} SET value=15 WHERE id=1").format(relation))
    with pytest.raises(RunError, match="append_key_conflict"):
        run(load_config(path))
    assert snapshot(path) == previous


def test_static_mutable_promotion_and_empty_policy(source, tmp_path: Path) -> None:
    pg, relation, name = source
    path = write_config(
        tmp_path,
        name,
        strategy="STATIC_MUTABLE",
        static_mutable=changes(partition_column="observed", mutable_days=1, empty_mutable="allow"),
    )
    pg.execute(
        sql.SQL("""
        INSERT INTO {} VALUES (1,10,now()-interval '5 days', NULL),
                              (2,20,now()-interval '26 hours', NULL),
                              (3,30,now()-interval '1 hour', NULL)
        """).format(relation)
    )
    run(load_config(path))
    # Simulate a previously published boundary before the second record aged out.
    with duckdb.connect(str(load_config(path).path)) as db:
        db.execute("UPDATE ops.checkpoints SET watermark=watermark-INTERVAL '6 hours'")
    previous = snapshot(path)
    observed = pg.execute(
        sql.SQL("SELECT observed FROM {} WHERE id=2").format(relation)
    ).fetchone()[0]
    pg.execute(sql.SQL("DELETE FROM {} WHERE id IN (2,3)").format(relation))
    with pytest.raises(RunError, match="mutable_promotion_missing"):
        run(load_config(path))
    assert snapshot(path) == previous
    pg.execute(sql.SQL("INSERT INTO {} VALUES (2,21,%s,NULL)").format(relation), [observed])
    run(load_config(path))
    assert snapshot(path)[0] == [(1, 10), (2, 21)]  # aged out and retained, mutable now empty
    run(load_config(path))
    assert snapshot(path)[0] == [(1, 10), (2, 21)]
    pg.execute(sql.SQL("UPDATE {} SET value=22 WHERE id=2").format(relation))
    with pytest.raises(RunError, match="static_history_or_partition_changed"):
        run(load_config(path))


def add_transform(path: Path, *, null_dates: str = "include", empty: str = "allow") -> None:
    config = yaml.safe_load(path.read_text())
    config["datasets"].append(
        {
            "id": "by_day",
            "layer": "silver",
            "table": "by_day",
            "depends_on": ["source_data"],
            "sql": "batch.sql",
            "transform_strategy": "DATE_BATCH",
            "date_batch": {
                "relation": "source_data",
                "date_column": "day",
                "batch_days": 2,
                "null_dates": null_dates,
                "empty": empty,
            },
            "columns": [
                {"source": "key", "target": "key", "type": "BIGINT"},
                {"source": "value", "target": "value", "type": "INTEGER"},
                {"source": "day", "target": "day", "type": "DATE"},
            ],
        }
    )
    path.write_text(yaml.safe_dump(config))
    (path.parent / "batch.sql").write_text(
        "SELECT key, value, day FROM source_data WHERE {{batch_filter}}"
    )


def test_date_batches_match_standard_and_roll_back_failed_batch(source, tmp_path: Path) -> None:
    pg, relation, name = source
    path = write_config(tmp_path, name)
    pg.execute(
        sql.SQL("""
        INSERT INTO {} VALUES (1,1,now(),DATE '2025-01-01'),
                              (2,2,now(),DATE '2025-01-03'),
                              (3,3,now(),NULL)
        """).format(relation)
    )
    add_transform(path)
    plan = load_config(path)
    run(plan)
    progress = history(plan, 1)[0]["date_batches"]
    assert [batch["inserted_rows"] for batch in progress] == [1, 1, 1]
    assert progress[0]["upper_date"] == progress[1]["lower_date"]
    with duckdb.connect(str(plan.path), read_only=True) as db:
        before = db.execute("SELECT * FROM silver.by_day ORDER BY key").fetchall()
    configuration = yaml.safe_load(path.read_text())
    # A narrowing cast succeeds in the first batch and fails at the boundary batch.
    configuration["datasets"][-1]["columns"][1]["type"] = "SMALLINT"
    path.write_text(yaml.safe_dump(configuration))
    pg.execute(sql.SQL("UPDATE {} SET value=50000 WHERE id=2").format(relation))
    with pytest.raises(RunError, match="transformation_failed"):
        run(load_config(path))
    with duckdb.connect(str(plan.path), read_only=True) as db:
        assert db.execute("SELECT * FROM silver.by_day ORDER BY key").fetchall() == before
    pg.execute(sql.SQL("UPDATE {} SET value=2 WHERE id=2").format(relation))
    dataset = configuration["datasets"][-1]
    dataset.pop("date_batch")
    dataset["transform_strategy"] = "STANDARD"
    dataset["columns"][1]["type"] = "INTEGER"
    path.write_text(yaml.safe_dump(configuration))
    (tmp_path / "batch.sql").write_text("SELECT key, value, day FROM source_data")
    run(load_config(path))
    with duckdb.connect(str(plan.path), read_only=True) as db:
        assert db.execute("SELECT * FROM silver.by_day ORDER BY key").fetchall() == before


def test_date_batch_empty_null_and_unsafe_sql(source, tmp_path: Path) -> None:
    pg, relation, name = source
    path = write_config(tmp_path, name)
    add_transform(path, null_dates="error", empty="error")
    with pytest.raises(RunError, match="date_batch_empty_source"):
        run(load_config(path))
    pg.execute(
        sql.SQL("INSERT INTO {} VALUES (1, 1, %s, NULL)").format(relation), [datetime.now(UTC)]
    )
    with pytest.raises(RunError, match="date_batch_null_dates"):
        run(load_config(path))
    (tmp_path / "batch.sql").write_text("SELECT count(*) FROM source_data WHERE {{batch_filter}}")
    with pytest.raises(ConfigError, match="DATE_BATCH requires a projection"):
        load_config(path)


def test_incremental_bounded_windows_and_interrupted_publication(source, tmp_path: Path) -> None:
    import subprocess
    import sys

    pg, relation, name = source
    path = write_config(
        tmp_path,
        name,
        load_type="INCREMENTAL",
        incremental=changes(
            watermark="observed",
            max_window_days=1,
            lookback_days=0,
            start_at=(datetime.now(UTC) - timedelta(days=4)).isoformat(),
        ),
    )
    pg.execute(
        sql.SQL("""
        INSERT INTO {} VALUES (1,10,now()-interval '84 hours', NULL),
                              (2,20,now()-interval '60 hours', NULL),
                              (3,30,now()-interval '36 hours', NULL)
        """).format(relation)
    )
    run(load_config(path))
    previous = snapshot(path)
    assert previous[0] == [(1, 10)]
    command = """
import os, sys
from pathlib import Path
from duckbridge.config import load_config
from duckbridge.runner import run
run(load_config(Path(sys.argv[1])), before_commit=lambda: os._exit(79))
"""
    result = subprocess.run(
        [sys.executable, "-c", command, str(path)],
        capture_output=True,
        timeout=20,
        check=False,
    )
    assert result.returncode == 79, result.stderr
    # Recovery takes the writer lock before reopening the interrupted transaction.
    run(load_config(path))
    recovered = snapshot(path)
    assert recovered[0] == [(1, 10), (2, 20)]
    assert recovered[1][0] == previous[1][0] + timedelta(days=1)
    assert recovered[2][0] == previous[2][0] + 1
    assert history(load_config(path), 2)[1]["status"] == "abandoned"


def test_static_default_rejects_empty_mutable_even_with_historical_rows(
    source, tmp_path: Path
) -> None:
    pg, relation, name = source
    path = write_config(
        tmp_path,
        name,
        strategy="STATIC_MUTABLE",
        static_mutable=changes(partition_column="observed", mutable_days=1),
    )
    pg.execute(
        sql.SQL("INSERT INTO {} VALUES (1,10,now()-interval '3 days', NULL)").format(relation)
    )
    with pytest.raises(RunError, match="empty_mutable_slice"):
        run(load_config(path))
    with duckdb.connect(str(load_config(path).path), read_only=True) as db:
        assert db.execute("SELECT count(*) FROM ops.checkpoints").fetchone() == (0,)
        assert db.execute("SELECT count(*) FROM ops.publication_receipts").fetchone() == (0,)


def test_date_batch_accepts_high_date(tmp_path: Path) -> None:
    from duckbridge.config import Dataset
    from duckbridge.storage import current_catalog, initialize
    from duckbridge.strategies import date_transform

    dataset = Dataset.model_validate(
        {
            "id": "silver",
            "layer": "silver",
            "table": "silver",
            "depends_on": ["raw"],
            "sql": "projection.sql",
            "transform_strategy": "DATE_BATCH",
            "date_batch": {"relation": "raw", "date_column": "day", "batch_days": 1},
            "columns": [{"source": "day", "target": "day", "type": "TIMESTAMP"}],
        }
    )
    with duckdb.connect() as db:
        initialize(db)
        db.execute("CREATE TABLE input AS SELECT TIMESTAMP '9999-12-31 23:59:59' AS day")
        db.execute("CREATE TABLE stage(day TIMESTAMP)")
        date_transform(
            db,
            current_catalog(db),
            "stage",
            dataset,
            {"raw": "input"},
            "SELECT day FROM raw WHERE {{batch_filter}}",
            "sentinel",
        )
        assert (
            db.execute("SELECT * FROM stage").fetchall()
            == db.execute("SELECT * FROM input").fetchall()
        )


def test_changed_source_identity_leaves_checkpoint_and_data_unchanged(
    source, tmp_path: Path
) -> None:
    from duckbridge.storage import RunError

    pg, relation, name = source
    path = write_config(
        tmp_path, name, load_type="INCREMENTAL", incremental=changes(watermark="observed")
    )
    pg.execute(
        sql.SQL("INSERT INTO {} VALUES (1, 10, now()-interval '1 day', NULL)").format(relation)
    )
    run(load_config(path))
    prior = snapshot(path)
    original = pg.execute("SELECT source_id FROM duckbridge_source.identity").fetchone()
    try:
        pg.execute("UPDATE duckbridge_source.identity SET source_id = gen_random_uuid()")
        with pytest.raises(RunError, match="source_identity_mismatch"):
            run(load_config(path))
        assert snapshot(path) == prior
    finally:
        pg.execute("UPDATE duckbridge_source.identity SET source_id=%s", original)


def test_v4_checkpoint_preserved_and_requires_explicit_rebuild(source, tmp_path: Path) -> None:
    pg, relation, name = source
    path = write_config(
        tmp_path, name, load_type="INCREMENTAL", incremental=changes(watermark="observed")
    )
    pg.execute(
        sql.SQL("INSERT INTO {} VALUES (1, 10, now()-interval '1 day', NULL)").format(relation)
    )
    plan = load_config(path)
    run(plan)
    old = snapshot(path)
    with duckdb.connect(str(plan.path)) as db:
        db.execute(
            "ALTER TABLE ops.checkpoints DROP COLUMN source_id; UPDATE ops.catalog SET version=4"
        )
    with pytest.raises(RunError, match="legacy_checkpoint_requires_rebuild"):
        run(plan)
    assert snapshot(path) == old
    with duckdb.connect(str(plan.path), read_only=True) as db:
        assert db.execute("SELECT version FROM ops.catalog").fetchone() == (5,)
        assert db.execute("SELECT source_id FROM ops.checkpoints").fetchone() == (None,)


def test_credential_rotation_retains_source_identity(source, tmp_path: Path, monkeypatch) -> None:
    pg, relation, name = source
    path = write_config(
        tmp_path, name, load_type="INCREMENTAL", incremental=changes(watermark="observed")
    )
    plan = load_config(path)
    original = os.environ["DUCKBRIDGE_SYNTHETIC_DSN"]
    pg.execute(
        sql.SQL("INSERT INTO {} VALUES (1, 10, now()-interval '1 day', NULL)").format(relation)
    )
    run(plan)
    role_name = "rotate_" + uuid4().hex
    role = sql.Identifier(role_name)
    password = uuid4().hex
    pg.execute(sql.SQL("CREATE ROLE {} LOGIN PASSWORD {}").format(role, sql.Literal(password)))
    try:
        pg.execute(sql.SQL("GRANT duckbridge_reader TO {}").format(role))
        monkeypatch.setenv(
            "DUCKBRIDGE_SYNTHETIC_DSN", make_conninfo(original, user=role_name, password=password)
        )
        pg.execute(sql.SQL("INSERT INTO {} VALUES (2, 20, now(), NULL)").format(relation))
        run(plan)
        assert snapshot(path)[0] == [(1, 10), (2, 20)]
    finally:
        pg.execute(sql.SQL("DROP ROLE {}").format(role))
