"""Native Gold schema contracts shared by standalone and metadata publication."""

import hashlib
import json
from collections.abc import Sequence

import duckdb

from .config import DECIMAL, Plan
from .storage import RunError, current_catalog

type Column = tuple[str, str, bool]
type Signature = tuple[Column, ...]

# These types have exact PostgreSQL built-in counterparts in the pinned FDW.
PG_TYPES = {
    "BOOLEAN": "boolean",
    "SMALLINT": "smallint",
    "INTEGER": "integer",
    "BIGINT": "bigint",
    "REAL": "real",
    "FLOAT": "real",
    "DOUBLE": "double precision",
    "VARCHAR": "text",
    "DATE": "date",
    "TIMESTAMP": "timestamp without time zone",
    "TIMESTAMPTZ": "timestamp with time zone",
    "TIMESTAMP WITH TIME ZONE": "timestamp with time zone",
}


def pg_type(native: str) -> str:
    if native in PG_TYPES:
        return PG_TYPES[native]
    if DECIMAL.fullmatch(native):
        return "numeric" + native.removeprefix("DECIMAL")
    raise RunError("serving_unsupported_type")


def canonical(columns: Sequence[Sequence]) -> Signature:
    return tuple((name, kind, nullable) for name, kind, nullable in columns)


def digest(columns: Signature) -> str:
    return hashlib.sha256(
        json.dumps(columns, ensure_ascii=False, separators=(",", ":")).encode()
    ).hexdigest()


def compatible(previous: Signature, current: Signature) -> bool:
    return current[: len(previous)] == previous and all(col[2] for col in current[len(previous) :])


def native_signature(db: duckdb.DuckDBPyConnection, table: str) -> Signature:
    rows = db.execute(
        """
        SELECT column_name, data_type, is_nullable='YES'
        FROM information_schema.columns
        WHERE table_catalog=current_database() AND table_schema='gold' AND table_name=?
        ORDER BY ordinal_position
        """,
        [table],
    ).fetchall()
    if not rows:
        raise RunError("serving_gold_missing")
    columns = canonical(rows)
    for name, kind, _ in columns:
        if len(name.encode()) > 63:
            raise RunError("serving_column_name_too_long")
        pg_type(kind)
    return columns


def protect(
    db: duckdb.DuckDBPyConnection, tables: set[str], *, register: set[str] | None = None
) -> dict[str, Signature]:
    """Check published replacements and optionally reserve their schemas before target DDL."""
    relation = f"{current_catalog(db)}.ops.serving_contracts"
    previous = {
        table: canonical(json.loads(columns))
        for table, columns in db.execute(
            f"SELECT table_name,columns_json FROM {relation}"
        ).fetchall()
    }
    register = register or set()
    observed = {}
    for table in sorted((tables & previous.keys()) | register):
        columns = native_signature(db, table)
        if table in previous and not compatible(previous[table], columns):
            raise RunError("serving_incompatible_publication")
        if table in register:
            if table != table.lower() or any(
                name in table for name in ("read_csv", "read_parquet")
            ):
                raise RunError("serving_unsupported_table_name")
            observed[table] = columns
            db.execute(
                f"INSERT OR REPLACE INTO {relation} VALUES (?,?)",
                [table, json.dumps(columns, ensure_ascii=False)],
            )
    return observed


def published_gold(plan: Plan) -> set[str]:
    return {dataset.table for dataset in plan.datasets.values() if dataset.layer == "gold"}
