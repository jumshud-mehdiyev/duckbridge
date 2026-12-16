"""Build ordinary DuckBridge plans for the synthetic event workload."""

import hashlib
from pathlib import Path

import yaml

ASSETS = Path(__file__).parent
SCHEMA = "scale_events"
RELATIONS = {
    "events": {
        "event_no": "BIGINT",
        "event_key": "VARCHAR",
        "business_key": "VARCHAR",
        "recipient_id": "INTEGER",
        "channel_id": "INTEGER",
        "status_id": "INTEGER",
        "event_day": "DATE",
        "event_at": "TIMESTAMPTZ",
        "changed_at": "TIMESTAMPTZ",
        "amount": "DECIMAL(14,2)",
        "payload": "VARCHAR",
    },
    "recipients": {"recipient_id": "INTEGER", "org_id": "INTEGER"},
    "organizations": {"org_id": "INTEGER", "segment": "INTEGER"},
    "channels": {"channel_id": "INTEGER", "label": "VARCHAR"},
    "statuses": {"status_id": "INTEGER", "label": "VARCHAR"},
}
GOLD = {
    "event_day": "DATE",
    "segment": "INTEGER",
    "channel": "VARCHAR",
    "status": "VARCHAR",
    "events": "BIGINT",
    "businesses": "BIGINT",
    "amount": "DECIMAL(38,2)",
    "payload_chars": "BIGINT",
}
ENRICHED = {
    **RELATIONS["events"],
    **{name: GOLD[name] for name in ("segment", "channel", "status")},
}


def columns(types):
    return [
        {
            "source": name,
            "target": name,
            "type": kind,
            "nullable": name in {"amount", "payload", "payload_chars"},
        }
        for name, kind in types.items()
    ]


def write_plan(root, engine, strategy, budgets, extension):
    data = {
        "version": 1,
        "workspace": {
            "path": "out.duckdb",
            "threads": budgets.threads,
            "memory_mb": budgets.memory,
            "spill_mb": budgets.spill,
        },
        "sources": [
            {
                "id": "bench",
                "dsn_env": "DUCKBRIDGE_SYNTHETIC_DSN",
                "batch_size": 8192,
                "statement_timeout_s": min(3600, budgets.timeout),
                "extraction_timeout_s": min(3600, budgets.timeout),
            }
        ],
        "datasets": [],
    }
    if engine != "psycopg":
        with extension.open("rb") as stream:
            digest = hashlib.file_digest(stream, "sha256").hexdigest()
        data["postgres_extension"] = {
            "path": str(extension),
            "sha256": digest,
            "allow_unsigned_local_build": True,
        }
    for name, types in RELATIONS.items():
        extract = {
            "connection": "bench",
            "schema_name": SCHEMA,
            "table": name,
            "engine": engine,
            "count_mode": "EXACT",
        }
        if engine == "postgres_query":
            remote = f"remote_{name}.sql"
            (root / remote).write_text(f"SELECT {', '.join(types)} FROM {SCHEMA}.{name}")
            extract["remote_sql"] = remote
        key = next(iter(types))
        if name == "events":
            options = {"keys": [key], "start_at": "2020-01-01T00:00:00+00:00"}
            if strategy == "incremental":
                extract.update(
                    load_type="INCREMENTAL", incremental={**options, "watermark": "changed_at"}
                )
            elif strategy == "static_mutable":
                extract.update(
                    strategy="STATIC_MUTABLE",
                    static_mutable={**options, "partition_column": "event_at", "mutable_days": 2},
                )
        data["datasets"].append(
            {
                "id": name,
                "layer": "raw",
                "table": name,
                "extract": extract,
                "columns": columns(types),
                "rules": [{"id": "unique_key", "kind": "unique", "columns": [key]}],
            }
        )
    for name, layer, types, deps, query in (
        ("enriched", "silver", ENRICHED, list(RELATIONS), "silver.sql"),
        ("daily", "gold", GOLD, ["enriched"], "gold.sql"),
    ):
        (root / query).write_text((ASSETS / query).read_text())
        data["datasets"].append(
            {
                "id": name,
                "layer": layer,
                "table": name,
                "depends_on": deps,
                "sql": query,
                "columns": columns(types),
                "rules": [{"id": "nonempty", "kind": "row_count", "minimum": 1}],
            }
        )
    path = root / "benchmark.yaml"
    path.write_text(yaml.safe_dump(data, sort_keys=False))
    return path
