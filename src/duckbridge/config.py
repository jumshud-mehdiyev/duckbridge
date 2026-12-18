from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass
from datetime import datetime
from graphlib import CycleError, TopologicalSorter
from pathlib import Path
from typing import Annotated, Literal
from uuid import UUID

import duckdb
import yaml
from pydantic import (
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    StringConstraints,
    ValidationError,
    field_validator,
)

type ID = Annotated[str, StringConstraints(pattern=r"^[a-z][a-z0-9_]{0,62}$")]
type Identifier = Annotated[str, StringConstraints(pattern=r"^[^\x00-\x1f\x7f]+$", min_length=1)]
type Seconds = Annotated[int, Field(ge=1, le=86400)]
type Count = Annotated[int, Field(ge=0)]
type ConnectionLimit = Annotated[int, Field(ge=1, le=8)]

# OIDs for supported PostgreSQL built-in scalar types. Domains and arrays require
# an explicit projection from a source-owned view using supported types.
PG_TYPES = {
    "BOOLEAN": {16},
    "SMALLINT": {21},
    "INTEGER": {23},
    "BIGINT": {20},
    "REAL": {700},
    "DOUBLE": {701},
    "VARCHAR": {25, 1042, 1043},
    "DATE": {1082},
    "TIMESTAMP": {1114},
    "TIMESTAMPTZ": {1184},
    "DECIMAL": {1700},
}
DECIMAL = re.compile(r"DECIMAL\(([1-9][0-9]?),([0-9]{1,2})\)", re.ASCII)


class ConfigError(Exception):
    pass


def integer_one(value: object) -> object:
    if type(value) is not int or value != 1:
        raise ValueError("expected integer 1")
    return value


type VersionOne = Annotated[Literal[1], BeforeValidator(integer_one)]


class UniqueLoader(yaml.SafeLoader):
    def construct_mapping(self, node: yaml.MappingNode, deep: bool = False) -> dict:
        mapping = {}
        for key_node, value_node in node.value:
            key = self.construct_object(key_node, deep)
            if not isinstance(key, str) or key in mapping:
                raise ConfigError("YAML mapping keys must be unique strings")
            mapping[key] = self.construct_object(value_node, deep)
        return mapping


class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class PostgresExtension(StrictModel):
    path: Identifier
    sha256: Annotated[str, StringConstraints(pattern=r"^[0-9a-f]{64}$")]
    allow_unsigned_local_build: bool = False


class Workspace(StrictModel):
    path: Identifier
    busy_timeout_ms: Annotated[int, Field(ge=0, le=60000)] = 2000
    threads: Annotated[int, Field(ge=1, le=64)] = 2
    memory_mb: Annotated[int, Field(ge=32)] = 512
    spill_mb: Annotated[int, Field(ge=0)] = 512
    connection_limit: ConnectionLimit = 1


class Source(StrictModel):
    id: ID
    dsn_env: Annotated[str, StringConstraints(pattern=r"^[A-Z_][A-Z0-9_]*$")]
    expected_identity: str | None = None

    @field_validator("expected_identity")
    @classmethod
    def valid_identity(cls, value: str | None) -> str | None:
        return str(UUID(value)) if value is not None else None

    batch_size: Annotated[int, Field(ge=1, le=100000)] = 1000
    connect_timeout_s: Annotated[int, Field(ge=2, le=120)] = 5
    statement_timeout_s: Seconds = 30
    idle_timeout_s: Seconds = 60
    extraction_timeout_s: Seconds = 300
    connection_limit: ConnectionLimit = 1


class Column(StrictModel):
    source: Identifier
    target: Identifier
    type: str
    nullable: bool = True


class ChangeWindow(StrictModel):
    keys: list[Identifier] = Field(min_length=1)
    start_at: str
    lookback_days: Annotated[int, Field(ge=0, le=3650)] = 0

    @field_validator("start_at")
    @classmethod
    def zoned_start(cls, value: str) -> str:
        parsed = datetime.fromisoformat(value)
        if parsed.utcoffset() is None:
            raise ValueError("start_at needs an explicit time zone")
        return value


class Incremental(ChangeWindow):
    deletes: Literal["ignore"] = "ignore"
    watermark: Identifier
    mode: Literal["append", "upsert"] = "upsert"
    max_window_days: Annotated[int, Field(ge=1, le=3650)] | None = None


class StaticMutable(ChangeWindow):
    partition_column: Identifier
    mutable_days: Annotated[int, Field(ge=1, le=3650)]
    empty_mutable: Literal["error", "allow"] = "error"


class DateBatch(StrictModel):
    relation: ID
    date_column: Identifier
    batch_days: Annotated[int, Field(ge=1, le=3650)]
    max_batches: Annotated[int, Field(ge=1, le=10000)] = 1000
    null_dates: Literal["error", "include", "skip"] = "error"
    empty: Literal["allow", "error"] = "allow"


class Extract(StrictModel):
    connection: ID
    schema_name: Identifier
    table: Identifier
    engine: Literal["psycopg", "attach", "postgres_query"] = "psycopg"
    load_type: Literal["FULL_REFRESH", "INCREMENTAL"] = "FULL_REFRESH"
    strategy: Literal["STANDARD", "STATIC_MUTABLE"] = "STANDARD"
    count_mode: Literal["EXACT", "NONE"] | None = None
    exact_count: bool | None = None
    remote_sql: str | None = None
    incremental: Incremental | None = None
    static_mutable: StaticMutable | None = None

    @property
    def changes(self) -> Incremental | StaticMutable | None:
        return self.incremental or self.static_mutable

    @property
    def count_exact(self) -> bool:
        return self.count_mode == "EXACT" if self.count_mode is not None else bool(self.exact_count)


class Rule(StrictModel):
    id: ID
    kind: Literal["not_null", "unique", "row_count", "sql"]
    columns: list[Identifier] = Field(default_factory=list)
    minimum: Count | None = None
    maximum: Count | None = None
    sql: str | None = None
    blocking: bool = True


class Dataset(StrictModel):
    id: ID
    layer: Literal["raw", "silver", "gold"]
    table: ID
    depends_on: list[ID] = Field(default_factory=list)
    extract: Extract | None = None
    sql: str | None = None
    columns: list[Column] = Field(min_length=1)
    rules: list[Rule] = Field(default_factory=list)
    contract_version: VersionOne = 1
    transform_strategy: Literal["STANDARD", "DATE_BATCH"] = "STANDARD"
    date_batch: DateBatch | None = None


class Config(StrictModel):
    version: VersionOne
    workspace: Workspace
    postgres_extension: PostgresExtension | None = None
    sources: list[Source] = Field(min_length=1)
    datasets: list[Dataset] = Field(min_length=1)


@dataclass(frozen=True)
class Plan:
    workspace: Workspace
    path: Path
    sources: dict[str, Source]
    datasets: dict[str, Dataset]
    order: tuple[str, ...]
    queries: dict[tuple[str, str], str]
    config_digest: str
    sql_digest: str
    postgres_extension: PostgresExtension | None
    remote_queries: dict[str, str]


def quote(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def unique(values: list, subject: str) -> None:
    if len(values) != len(set(values)):
        raise ConfigError(f"duplicate {subject}")


def topological(datasets: dict[str, Dataset]) -> tuple[str, ...]:
    graph = TopologicalSorter({key: datasets[key].depends_on for key in sorted(datasets)})
    try:
        graph.prepare()
    except CycleError:
        raise ConfigError("dataset dependency cycle") from None
    order = []
    while graph.is_active():
        ready = sorted(graph.get_ready())
        order.extend(ready)
        graph.done(*ready)
    return tuple(order)


BATCH_FILTER = "{{batch_filter}}"
# A single input and identifier-only projection give UNION ALL equivalence by
# construction. More expressive SQL stays in STANDARD until explicitly supported.
BATCH_COLUMN = r"[a-z_][a-z_0-9]*(?:\s+AS\s+[a-z_][a-z_0-9]*)?"
BATCH_SELECT = re.compile(
    rf"SELECT\s+{BATCH_COLUMN}(?:\s*,\s*{BATCH_COLUMN})*\s+FROM\s+"
    r"([a-z][a-z_0-9]*)\s+WHERE\s+\{\{batch_filter\}\}",
    re.IGNORECASE | re.ASCII,
)


def validate_extract(dataset: Dataset) -> None:
    spec = dataset.extract
    assert spec is not None
    incremental = spec.load_type == "INCREMENTAL"
    static = spec.strategy == "STATIC_MUTABLE"
    if (
        (incremental and static)
        or incremental != (spec.incremental is not None)
        or static != (spec.static_mutable is not None)
    ):
        raise ConfigError(f"invalid change strategy settings in {dataset.id}")
    if changes := spec.changes:
        if spec.engine != "psycopg":
            raise ConfigError(f"change strategies require the psycopg engine in {dataset.id}")
        unique(changes.keys, "change key")
        columns = {col.target: col for col in dataset.columns}
        tick = changes.watermark if isinstance(changes, Incremental) else changes.partition_column
        if tick not in columns or columns[tick].type != "TIMESTAMPTZ" or columns[tick].nullable:
            raise ConfigError(f"change timestamp must map to non-null TIMESTAMPTZ in {dataset.id}")
        if any(key not in columns or columns[key].nullable for key in changes.keys):
            raise ConfigError(f"change keys must map to non-null columns in {dataset.id}")
        if tick in changes.keys:
            raise ConfigError(f"change timestamp cannot be part of the key in {dataset.id}")


def read_query(
    root: Path,
    filename: str,
    dependencies: set[str] | None,
    parser: duckdb.DuckDBPyConnection,
    assets: dict[str, str] | None = None,
    batch_relation: str | None = None,
) -> str:
    try:
        relative = Path(filename)
        if relative.is_absolute() or ".." in relative.parts or relative.suffix != ".sql":
            raise ConfigError("SQL paths must be relative .sql files within the config directory")
        if assets is None:
            path = (root / relative).resolve()
            if not path.is_relative_to(root):
                raise ConfigError(
                    "SQL paths must be relative .sql files within the config directory"
                )
            query = path.read_text(encoding="utf-8")
        elif filename in assets:
            query = assets[filename]
        else:
            raise ConfigError("SQL asset is missing from the stored revision")
        if batch_relation is not None:
            template = query.strip().removesuffix(";").rstrip()
            match = BATCH_SELECT.fullmatch(template)
            if match is None or match[1] != batch_relation:
                raise ConfigError(
                    "DATE_BATCH requires a projection from its relation and one batch filter"
                )
            query = template.replace(BATCH_FILTER, "TRUE")
        statements = parser.extract_statements(query)
        if len(statements) != 1 or statements[0].type != duckdb.StatementType.SELECT:
            raise ConfigError("SQL must contain one SELECT")
        statement = statements[0].query.strip().removesuffix(";")
        if dependencies is None:
            return statement
        names = parser.get_table_names(statement, qualified=True)
        # Qualified names include an optional DuckDB-rendered alias. Keep the
        # qualification check so a published relation cannot bypass its binding.
        bindings = [
            re.fullmatch(r'("[a-z][a-z0-9_]*"|[a-z][a-z0-9_]*)(?: AS .+)?', name) for name in names
        ]
        relations = {binding[1].strip('"') for binding in bindings if binding}
        if any(binding is None for binding in bindings) or relations != dependencies:
            raise ConfigError("SQL relation references must match declared dependencies")
        return template if batch_relation is not None else statement
    except (OSError, ValueError, RuntimeError, duckdb.Error):
        raise ConfigError("SQL input could not be read or parsed") from None


def validate_rule(rule: Rule, columns: set[str]) -> None:
    unique(rule.columns, "quality rule column")
    if rule.kind in {"not_null", "unique"}:
        valid = (
            bool(rule.columns)
            and set(rule.columns) <= columns
            and rule.sql is None
            and rule.minimum is None
            and rule.maximum is None
        )
    elif rule.kind == "row_count":
        valid = (
            not rule.columns
            and rule.sql is None
            and (rule.minimum is not None or rule.maximum is not None)
            and (rule.minimum is None or rule.maximum is None or rule.minimum <= rule.maximum)
        )
    else:
        valid = (
            bool(rule.sql) and not rule.columns and rule.minimum is None and rule.maximum is None
        )
    if not valid:
        raise ConfigError(f"invalid quality rule {rule.id}")


def read_config(filename: Path) -> tuple[Config, bytes]:
    try:
        filename = filename.resolve()
        content = filename.read_bytes()
        config = Config.model_validate(yaml.load(content, Loader=UniqueLoader))
    except ValidationError as exc:
        # Do not expose unknown keys or input values in diagnostics.
        raise ConfigError(f"configuration schema invalid ({exc.error_count()} errors)") from None
    except (OSError, ValueError, RuntimeError, yaml.YAMLError):
        raise ConfigError("configuration could not be read or parsed") from None
    return config, content


def load_config(filename: Path) -> Plan:
    config, content = read_config(filename)
    return compile_config(config, filename.resolve().parent, hashlib.sha256(content).hexdigest())


def compile_config(
    config: Config, root: Path, config_digest: str, assets: dict[str, str] | None = None
) -> Plan:
    unique([s.id for s in config.sources], "source ID")
    unique([d.id for d in config.datasets], "dataset ID")
    unique([(d.layer, d.table) for d in config.datasets], "dataset target")
    if any(s.extraction_timeout_s < s.connect_timeout_s for s in config.sources):
        raise ConfigError("extraction timeout must cover connection timeout")
    sources = {s.id: s for s in config.sources}
    datasets = {d.id: d for d in config.datasets}
    layers = {"raw": 0, "silver": 1, "gold": 2}

    for dataset in datasets.values():
        unique(dataset.depends_on, "dependency")
        unique([c.target.lower() for c in dataset.columns], "target column")
        unique([r.id for r in dataset.rules], "quality rule ID")
        for column in dataset.columns:
            decimal = DECIMAL.fullmatch(column.type)
            if column.type in PG_TYPES and column.type != "DECIMAL":
                continue
            if decimal and 0 <= int(decimal[2]) <= int(decimal[1]) <= 38:
                continue
            raise ConfigError(f"unsupported column type in {dataset.id}")
        for rule in dataset.rules:
            validate_rule(rule, {c.target for c in dataset.columns})
        if set(dataset.depends_on) - datasets.keys():
            raise ConfigError(f"missing dependency in {dataset.id}")

    order = topological(datasets)
    queries = {}
    digest = hashlib.sha256()
    remote_queries = {}
    with duckdb.connect(
        config={
            "enable_external_access": "false",
            "threads": "1",
            "autoinstall_known_extensions": "false",
            "autoload_known_extensions": "false",
        }
    ) as parser:
        for key in order:
            dataset = datasets[key]
            if (dataset.transform_strategy == "DATE_BATCH") != (dataset.date_batch is not None):
                raise ConfigError(f"invalid DATE_BATCH settings in {key}")
            if dataset.layer == "raw":
                if (
                    not dataset.extract
                    or dataset.extract.connection not in sources
                    or dataset.sql is not None
                    or dataset.depends_on
                    or dataset.date_batch is not None
                ):
                    raise ConfigError(f"invalid Raw extraction definition in {key}")
                validate_extract(dataset)
                spec = dataset.extract
                source = sources[spec.connection]
                if spec.count_mode is not None and spec.exact_count is not None:
                    raise ConfigError(f"choose count_mode or exact_count in {key}")
                if (spec.engine == "postgres_query") != bool(spec.remote_sql):
                    raise ConfigError(f"postgres_query requires a remote_sql file in {key}")
                if spec.engine != "psycopg":
                    if config.postgres_extension is None:
                        raise ConfigError(
                            f"native extraction requires a pinned postgres_extension in {key}"
                        )
                    if source.connection_limit > config.workspace.connection_limit:
                        raise ConfigError(
                            f"source connection limit exceeds workspace limit in {key}"
                        )
                    if spec.count_exact and source.connection_limit != 1:
                        raise ConfigError(
                            f"EXACT native extraction requires one source connection in {key}"
                        )
                if spec.remote_sql:
                    remote_queries[key] = read_query(root, spec.remote_sql, None, parser, assets)
                projection = [c.source for c in dataset.columns]
                unique(projection, "Raw projection")
                if spec.engine != "psycopg":
                    unique([column.lower() for column in projection], "native Raw projection")
                pg_names = [dataset.extract.schema_name, dataset.extract.table, *projection]
                if any(len(name.encode()) > 63 for name in pg_names):
                    raise ConfigError(f"PostgreSQL identifier exceeds 63 bytes in {key}")
            else:
                if (
                    dataset.extract
                    or not dataset.sql
                    or not dataset.depends_on
                    or any(
                        layers[datasets[d].layer] > layers[dataset.layer]
                        for d in dataset.depends_on
                    )
                ):
                    raise ConfigError(f"invalid transformation definition in {key}")
                batch = dataset.date_batch
                if batch is not None:
                    if dataset.depends_on != [batch.relation]:
                        raise ConfigError(
                            f"DATE_BATCH requires exactly its declared relation in {key}"
                        )
                    columns = {col.target: col.type for col in datasets[batch.relation].columns}
                    if columns.get(batch.date_column) not in {"DATE", "TIMESTAMP", "TIMESTAMPTZ"}:
                        raise ConfigError(f"invalid DATE_BATCH date column in {key}")
                queries[key, ""] = read_query(
                    root,
                    dataset.sql,
                    set(dataset.depends_on),
                    parser,
                    assets,
                    batch.relation if batch is not None else None,
                )
            for rule in dataset.rules:
                if rule.sql is not None:
                    queries[key, rule.id] = read_query(
                        root, rule.sql, {"candidate"}, parser, assets
                    )
    for query_key, query in sorted(queries.items()):
        digest.update(repr((query_key, query)).encode())
    for remote_key, query in sorted(remote_queries.items()):
        digest.update(repr(("remote", remote_key, query)).encode())
    extension = config.postgres_extension
    try:
        if extension:
            extension = extension.model_copy(
                update={"path": str((root / extension.path).resolve())}
            )
        workspace_path = (root / config.workspace.path).resolve()
    except (OSError, RuntimeError, ValueError):
        raise ConfigError("workspace path could not be resolved") from None
    return Plan(
        config.workspace,
        workspace_path,
        sources,
        datasets,
        order,
        queries,
        config_digest,
        digest.hexdigest(),
        extension,
        remote_queries,
    )
