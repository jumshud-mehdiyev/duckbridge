"""PostgreSQL revision storage and the versioned control-plane catalog."""

from __future__ import annotations

import hashlib
import json
import os
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import replace
from importlib.resources import files
from pathlib import Path
from typing import Annotated, Literal
from uuid import UUID, uuid4
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import psycopg
import yaml
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from pydantic import Field, StringConstraints, TypeAdapter, ValidationError, model_validator

from .config import (
    ID,
    Config,
    ConfigError,
    Plan,
    StrictModel,
    UniqueLoader,
    compile_config,
    read_config,
)
from .storage import RunError

type Connection = psycopg.Connection[dict]
SCHEMA_LOCK = 912708021
EXECUTION_LOCK = 912708022


class ServingMapping(StrictModel):
    dataset: ID
    server_ref: ID
    schema_name: ID
    table_name: ID
    allow_additive: bool = False


class ServingTarget(StrictModel):
    dsn_env: Annotated[str, StringConstraints(pattern=r"^[A-Z_][A-Z0-9_]*$")]
    database_path: str
    reader_role: ID

    @model_validator(mode="after")
    def check_path(self) -> ServingTarget:
        path = Path(self.database_path)
        if (
            not path.is_absolute()
            or ".." in path.parts
            or any(ord(c) < 32 for c in self.database_path)
        ):
            raise ValueError("expected a local absolute serving database path")
        return self


type WallTime = Annotated[str, StringConstraints(pattern=r"^(?:[01][0-9]|2[0-3]):[0-5][0-9]$")]
type RetryCode = Literal[
    "source_database_error",
    "native_source_error",
    "source_statement_timeout",
    "source_elapsed_timeout",
    "interrupted_run",
]


class Schedule(StrictModel):
    timezone: str = "UTC"
    window_start: WallTime | None = None
    window_end: WallTime | None = None
    enqueue_daily: bool = False
    dependencies: list[ID] = Field(default_factory=list)
    max_attempts: Annotated[int, Field(ge=1, le=10)] = 1
    retry_interval_s: Annotated[int, Field(ge=1, le=86400)] = 300
    retry_on: list[RetryCode] = Field(default_factory=list)
    log_retention_days: Annotated[int, Field(ge=1, le=3650)] = 30

    @model_validator(mode="after")
    def check_policy(self) -> Schedule:
        try:
            ZoneInfo(self.timezone)
        except (ValueError, ZoneInfoNotFoundError):
            raise ValueError("invalid IANA timezone") from None
        if (self.window_start is None) != (self.window_end is None):
            raise ValueError("both window endpoints are required")
        if self.window_start is not None and self.window_start == self.window_end:
            raise ValueError("window endpoints must differ")
        if self.enqueue_daily and self.window_start is None:
            raise ValueError("daily scheduling requires a window")
        if len(set(self.dependencies)) != len(self.dependencies):
            raise ValueError("duplicate external dependency")
        return self


def schedule_for(pg: Connection, revision: UUID) -> Schedule:
    row = pg.execute(
        "SELECT schedule_options FROM duckbridge_meta.revision WHERE revision_id=%s", [revision]
    ).fetchone()
    if row is None:
        raise RunError("metadata_revision_not_found")
    try:
        return Schedule.model_validate(row["schedule_options"])
    except ValidationError:
        raise ConfigError("invalid stored schedule policy") from None


class PipelineOptions(StrictModel):
    order: Annotated[list[ID], Field(min_length=1)] | None = None
    serving: list[ServingMapping] = Field(default_factory=list)
    schedule: Schedule = Field(default_factory=Schedule)
    serving_target: ServingTarget | None = None


def connect() -> Connection:
    dsn = os.environ.get("DUCKBRIDGE_METADATA_DSN")
    if not dsn:
        raise RunError("metadata_dsn_missing")
    return psycopg.connect(
        dsn,
        autocommit=True,
        row_factory=dict_row,
        connect_timeout=5,
        tcp_user_timeout=5000,
        options="-c statement_timeout=15000 -c lock_timeout=5000 -c timezone=UTC",
    )


def migrate(pg: Connection) -> list[int]:
    migrations = sorted(files("duckbridge").joinpath("migrations").iterdir(), key=lambda p: p.name)
    available = {
        int(path.name.split("_", 1)[0]): path.read_text(encoding="utf-8")
        for path in migrations
        if path.name.endswith(".sql")
    }
    with pg.transaction():
        pg.execute("SELECT pg_advisory_xact_lock(%s)", [SCHEMA_LOCK])
        pg.execute("CREATE SCHEMA IF NOT EXISTS duckbridge_meta")
        pg.execute("""
            CREATE TABLE IF NOT EXISTS duckbridge_meta.schema_migration (
                version int PRIMARY KEY, sha256 text NOT NULL,
                applied_at timestamptz NOT NULL DEFAULT clock_timestamp()
            )
            """)
        ledger = {
            row["version"]: row["sha256"]
            for row in pg.execute("SELECT version, sha256 FROM duckbridge_meta.schema_migration")
        }
        if list(sorted(ledger)) != list(sorted(available))[: len(ledger)]:
            raise RunError("unsupported_metadata_schema_version")
        for version, sql in sorted(available.items()):
            digest = hashlib.sha256(sql.encode()).hexdigest()
            if version in ledger:
                if ledger[version] != digest:
                    raise RunError("metadata_migration_checksum_mismatch")
                continue
            pg.execute(sql)
            pg.execute(
                "INSERT INTO duckbridge_meta.schema_migration VALUES (%s, %s)", [version, digest]
            )
    return sorted(available)


@contextmanager
def execution_claim(pg: Connection) -> Iterator[None]:
    row = pg.execute("SELECT pg_try_advisory_lock(%s) AS acquired", [EXECUTION_LOCK]).fetchone()
    if not row or not row["acquired"]:
        raise RunError("metadata_workspace_busy")
    try:
        yield
    finally:
        # A dead session already released its lock. Preserve the original failure.
        if not pg.closed:
            try:
                pg.execute("SELECT pg_advisory_unlock(%s)", [EXECUTION_LOCK])
            except psycopg.Error:
                pg.close()


def pipeline_key(value: str) -> str:
    try:
        return TypeAdapter(ID).validate_python(value)
    except ValidationError:
        raise ConfigError("invalid pipeline key") from None


def workspace(pg: Connection) -> dict:
    row = pg.execute("SELECT path, duckdb_id FROM duckbridge_meta.workspace").fetchone()
    if not row:
        raise RunError("metadata_workspace_unconfigured")
    return row


def validate_options(plan: Plan, options: PipelineOptions) -> tuple[str, ...]:
    order = tuple(options.order) if options.order is not None else plan.order
    if len(order) != len(plan.order) or set(order) != set(plan.order):
        raise ConfigError("pipeline order must name every dataset once")
    seen: set[str] = set()
    for key in order:
        if set(plan.datasets[key].depends_on) - seen:
            raise ConfigError("pipeline order violates dataset dependencies")
        seen.add(key)
    if options.serving_target is not None and not options.serving:
        raise ConfigError("serving target requires Gold mappings")
    destinations: set[tuple[str, str]] = set()
    for mapping in options.serving:
        dataset = plan.datasets.get(mapping.dataset)
        destination = (mapping.schema_name, mapping.table_name)
        if dataset is None or dataset.layer != "gold" or destination in destinations:
            raise ConfigError("invalid Gold serving mapping")
        destinations.add(destination)
    return order


def read_options(path: Path | None) -> PipelineOptions:
    if path is None:
        return PipelineOptions()
    try:
        return PipelineOptions.model_validate(yaml.load(path.read_bytes(), Loader=UniqueLoader))
    except (OSError, ValueError, yaml.YAMLError):
        raise ConfigError("invalid pipeline options") from None


def revision_digest(config: Config, assets: dict[str, str], options: PipelineOptions) -> str:
    content = config.model_dump()
    content["sources"].sort(key=lambda row: row["id"])
    content["datasets"].sort(key=lambda row: row["id"])
    # New optional settings must not invalidate immutable pre-strategy revisions.
    for dataset in content["datasets"]:
        if dataset["transform_strategy"] == "STANDARD":
            dataset.pop("transform_strategy")
        if dataset["date_batch"] is None:
            dataset.pop("date_batch")
        if (extract := dataset["extract"]) is not None:
            for field in ("incremental", "static_mutable"):
                if extract[field] is None:
                    extract.pop(field)
    settings = options.model_dump()
    if options.schedule == Schedule():
        settings.pop("schedule")
    if options.serving_target is None:
        settings.pop("serving_target")
    for mapping in settings["serving"]:
        if not mapping["allow_additive"]:
            mapping.pop("allow_additive")
    settings["serving"].sort(key=lambda row: (row["schema_name"], row["table_name"]))
    return hashlib.sha256(
        json.dumps([content, assets, settings], sort_keys=True).encode()
    ).hexdigest()


def asset_snapshot(plan: Plan) -> dict[str, str]:
    assets = {}
    for key, dataset in plan.datasets.items():
        if dataset.sql:
            assets[dataset.sql] = plan.queries[key, ""]
        if dataset.extract and dataset.extract.remote_sql:
            assets[dataset.extract.remote_sql] = plan.remote_queries[key]
        for rule in dataset.rules:
            if rule.sql:
                assets[rule.sql] = plan.queries[key, rule.id]
    return assets


def rows(pg: Connection, sql: str, revision: UUID) -> list[dict]:
    return pg.execute(sql, [revision]).fetchall()


def insert_datasets(pg: Connection, config: Config, revision: UUID) -> None:
    for dataset in config.datasets:
        key = dataset.id
        pg.execute(
            """INSERT INTO duckbridge_meta.dataset
               (revision_id,dataset_key,layer,table_name,sql_path,contract_version,transform_options)
               VALUES (%s,%s,%s,%s,%s,%s,%s)""",
            [
                revision,
                key,
                dataset.layer,
                dataset.table,
                dataset.sql,
                dataset.contract_version,
                Jsonb(dataset.model_dump(include={"transform_strategy", "date_batch"})),
            ],
        )
    for dataset in config.datasets:
        key = dataset.id
        if spec := dataset.extract:
            pg.execute(
                "INSERT INTO duckbridge_meta.source_table VALUES (%s,%s,%s,%s,%s,%s)",
                [
                    revision,
                    key,
                    spec.connection,
                    spec.schema_name,
                    spec.table,
                    Jsonb(spec.model_dump(exclude={"connection", "schema_name", "table"})),
                ],
            )
        for ordinal, col in enumerate(dataset.columns, 1):
            pg.execute(
                "INSERT INTO duckbridge_meta.dataset_column VALUES (%s,%s,%s,%s,%s,%s,%s)",
                [revision, key, ordinal, col.source, col.target, col.type, col.nullable],
            )
        for ordinal, dependency in enumerate(dataset.depends_on, 1):
            pg.execute(
                "INSERT INTO duckbridge_meta.dataset_dependency VALUES (%s,%s,%s,%s)",
                [revision, key, ordinal, dependency],
            )
        for ordinal, rule in enumerate(dataset.rules, 1):
            pg.execute(
                "INSERT INTO duckbridge_meta.quality_rule VALUES (%s,%s,%s,%s,%s,%s)",
                [
                    revision,
                    key,
                    ordinal,
                    rule.id,
                    rule.sql,
                    Jsonb(rule.model_dump(exclude={"id", "sql"})),
                ],
            )


def import_revision(
    pg: Connection, filename: Path, pipeline: str, options_path: Path | None = None
) -> UUID:
    pipeline = pipeline_key(pipeline)
    config, content = read_config(filename)
    plan = compile_config(config, filename.resolve().parent, hashlib.sha256(content).hexdigest())
    assets = asset_snapshot(plan)
    options = read_options(options_path)
    options.order = list(validate_options(plan, options))
    config.workspace.path = str(plan.path)
    config.postgres_extension = plan.postgres_extension
    digest = revision_digest(config, assets, options)
    with pg.transaction():
        pg.execute(
            "INSERT INTO duckbridge_meta.workspace(path) VALUES (%s) ON CONFLICT DO NOTHING",
            [config.workspace.path],
        )
        if workspace(pg)["path"] != config.workspace.path:
            raise ConfigError("metadata supports one workspace path")
        pg.execute(
            "INSERT INTO duckbridge_meta.pipeline VALUES (%s) ON CONFLICT DO NOTHING", [pipeline]
        )
        proposed = uuid4()
        inserted = pg.execute(
            """
            INSERT INTO duckbridge_meta.revision
                (revision_id,pipeline_key,digest,config_version,workspace_options,postgres_extension,schedule_options,serving_target)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT (pipeline_key,digest) DO NOTHING RETURNING revision_id
            """,
            [
                proposed,
                pipeline,
                digest,
                config.version,
                Jsonb(config.workspace.model_dump(exclude={"path"})),
                Jsonb(config.postgres_extension.model_dump())
                if config.postgres_extension
                else None,
                Jsonb(options.schedule.model_dump()),
                Jsonb(options.serving_target.model_dump()) if options.serving_target else None,
            ],
        ).fetchone()
        if not inserted:
            existing = pg.execute(
                """
                SELECT revision_id FROM duckbridge_meta.revision WHERE pipeline_key=%s AND digest=%s
                """,
                [pipeline, digest],
            ).fetchone()
            assert existing is not None
            return existing["revision_id"]
        for path, body in sorted(assets.items()):
            pg.execute(
                "INSERT INTO duckbridge_meta.sql_asset VALUES (%s,%s,%s)", [proposed, path, body]
            )
        for source in config.sources:
            pg.execute(
                "INSERT INTO duckbridge_meta.source_connection VALUES (%s,%s,%s,%s)",
                [
                    proposed,
                    source.id,
                    source.dsn_env,
                    Jsonb(source.model_dump(exclude={"id", "dsn_env"})),
                ],
            )
        insert_datasets(pg, config, proposed)
        for ordinal, key in enumerate(options.order, 1):
            pg.execute(
                "INSERT INTO duckbridge_meta.pipeline_step VALUES (%s,%s,%s)",
                [proposed, ordinal, key],
            )
        for mapping in options.serving:
            pg.execute(
                "INSERT INTO duckbridge_meta.serving_mapping VALUES (%s,%s,%s,%s,%s,%s)",
                [
                    proposed,
                    mapping.dataset,
                    mapping.server_ref,
                    mapping.schema_name,
                    mapping.table_name,
                    mapping.allow_additive,
                ],
            )
    return proposed


def load_revision(pg: Connection, pipeline: str, revision: UUID | None = None) -> tuple[UUID, Plan]:
    pipeline = pipeline_key(pipeline)
    meta = pg.execute(
        """
        SELECT r.* FROM duckbridge_meta.pipeline p
        JOIN duckbridge_meta.revision r ON r.pipeline_key=p.pipeline_key
        WHERE p.pipeline_key=%s AND r.revision_id=COALESCE(%s,p.active_revision)
        """,
        [pipeline, revision],
    ).fetchone()
    if meta is None:
        raise RunError("metadata_revision_not_found")
    key = meta["revision_id"]
    assets = {
        row["path"]: row["body"]
        for row in rows(
            pg, "SELECT path,body FROM duckbridge_meta.sql_asset WHERE revision_id=%s", key
        )
    }
    sources = [
        {"id": row["source_key"], "dsn_env": row["secret_env"], **row["options"]}
        for row in rows(
            pg,
            """
            SELECT source_key,secret_env,options FROM duckbridge_meta.source_connection
            WHERE revision_id=%s ORDER BY source_key
            """,
            key,
        )
    ]
    datasets = {
        row["dataset_key"]: {
            "id": row["dataset_key"],
            "table": row["table_name"],
            "layer": row["layer"],
            "sql": row["sql_path"],
            "contract_version": row["contract_version"],
            "columns": [],
            "depends_on": [],
            "rules": [],
            **row["transform_options"],
        }
        for row in rows(
            pg,
            """
            SELECT dataset_key,table_name,layer,sql_path,contract_version,transform_options
            FROM duckbridge_meta.dataset WHERE revision_id=%s ORDER BY dataset_key
            """,
            key,
        )
    }
    for row in rows(
        pg,
        """
        SELECT dataset_key,source_key,schema_name,table_name,options
        FROM duckbridge_meta.source_table WHERE revision_id=%s
        """,
        key,
    ):
        datasets[row["dataset_key"]]["extract"] = {
            "connection": row["source_key"],
            "schema_name": row["schema_name"],
            "table": row["table_name"],
            **row["options"],
        }
    for row in rows(
        pg,
        """
        SELECT dataset_key,source_name,target_name,data_type,nullable
        FROM duckbridge_meta.dataset_column WHERE revision_id=%s ORDER BY dataset_key,ordinal
        """,
        key,
    ):
        datasets[row["dataset_key"]]["columns"].append(
            {
                "source": row["source_name"],
                "target": row["target_name"],
                "type": row["data_type"],
                "nullable": row["nullable"],
            }
        )
    for row in rows(
        pg,
        """
        SELECT dataset_key,dependency_key FROM duckbridge_meta.dataset_dependency
        WHERE revision_id=%s ORDER BY dataset_key,ordinal
        """,
        key,
    ):
        datasets[row["dataset_key"]]["depends_on"].append(row["dependency_key"])
    for row in rows(
        pg,
        """
        SELECT dataset_key,rule_key,sql_path,options FROM duckbridge_meta.quality_rule
        WHERE revision_id=%s ORDER BY dataset_key,ordinal
        """,
        key,
    ):
        datasets[row["dataset_key"]]["rules"].append(
            {"id": row["rule_key"], "sql": row["sql_path"], **row["options"]}
        )
    try:
        config = Config.model_validate(
            {
                "version": meta["config_version"],
                "workspace": {**meta["workspace_options"], "path": workspace(pg)["path"]},
                "postgres_extension": meta["postgres_extension"],
                "sources": sources,
                "datasets": list(datasets.values()),
            }
        )
        options = revision_options(pg, key, meta)
    except ValidationError:
        raise ConfigError("stored revision schema invalid") from None
    digest = revision_digest(config, assets, options)
    if digest != meta["digest"]:
        raise RunError("metadata_revision_digest_mismatch")
    plan = compile_config(config, Path(config.workspace.path).parent, digest, assets)
    return key, replace(plan, order=validate_options(plan, options))


def revision_options(pg: Connection, key: UUID, meta: dict | None = None) -> PipelineOptions:
    if meta is None:
        meta = pg.execute(
            "SELECT * FROM duckbridge_meta.revision WHERE revision_id=%s", [key]
        ).fetchone()
    if meta is None:
        raise RunError("metadata_revision_not_found")
    try:
        return PipelineOptions.model_validate(
            {
                "order": [
                    row["dataset_key"]
                    for row in rows(
                        pg,
                        """
                    SELECT dataset_key FROM duckbridge_meta.pipeline_step
                    WHERE revision_id=%s ORDER BY ordinal
                    """,
                        key,
                    )
                ],
                "schedule": meta["schedule_options"],
                "serving_target": meta["serving_target"],
                "serving": rows(
                    pg,
                    """
                SELECT dataset_key AS dataset,server_ref,schema_name,table_name,allow_additive
                FROM duckbridge_meta.serving_mapping WHERE revision_id=%s ORDER BY schema_name,table_name
                """,
                    key,
                ),
            }
        )
    except ValidationError:
        raise ConfigError("stored pipeline options invalid") from None


def activate(pg: Connection, pipeline: str, revision: UUID) -> UUID:
    with pg.transaction():
        key, _ = load_revision(pg, pipeline, revision)
        pg.execute(
            "UPDATE duckbridge_meta.pipeline SET active_revision=%s WHERE pipeline_key=%s",
            [
                key,
                pipeline,
            ],
        )
    return key
