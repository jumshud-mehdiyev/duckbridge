"""Read metadata from PostgreSQL without scanning source rows."""

from __future__ import annotations

import re
from typing import Any

import psycopg
from psycopg.rows import dict_row

from .config import PG_TYPES
from .storage import RunError

COLUMNS = """
SELECT n.nspname AS schema, c.relname AS name, c.reltuples AS estimated_rows,
       pg_catalog.pg_total_relation_size(c.oid) AS bytes,
       a.attname AS column_name, a.atttypid AS oid,
       pg_catalog.format_type(a.atttypid,a.atttypmod) AS source_type,
       NOT a.attnotnull AS nullable,
       ARRAY(
           SELECT to_json(ARRAY(
               SELECT k.attname FROM unnest(i.indkey) WITH ORDINALITY AS v(attnum, ord)
               JOIN pg_catalog.pg_attribute k ON k.attrelid=c.oid AND k.attnum=v.attnum
               WHERE v.ord <= i.indnkeyatts ORDER BY v.ord
           ))
           FROM pg_catalog.pg_index i WHERE i.indrelid=c.oid AND i.indisunique
              AND i.indisvalid AND i.indpred IS NULL AND i.indexprs IS NULL
           ORDER BY i.indisprimary DESC, i.indexrelid
       ) AS unique_keys,
       ARRAY(
           SELECT k.attname FROM pg_catalog.pg_index i
           CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS v(attnum,ord)
           JOIN pg_catalog.pg_attribute k ON k.attrelid=c.oid AND k.attnum=v.attnum
           WHERE i.indrelid=c.oid AND i.indisprimary AND v.ord <= i.indnkeyatts
           ORDER BY v.ord
       ) AS primary_key
FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
JOIN pg_catalog.pg_attribute a ON a.attrelid=c.oid
WHERE c.relkind IN ('r','p') AND a.attnum>0 AND NOT a.attisdropped
  AND n.nspname NOT IN ('pg_catalog','information_schema')
  AND n.nspname !~ '^pg_(toast|temp)'
  AND pg_catalog.has_schema_privilege(n.oid,'USAGE')
  AND pg_catalog.has_table_privilege(c.oid,'SELECT')
  AND (%s::text IS NULL OR n.nspname=%s)
  AND (%s::text IS NULL OR c.relname=%s)
ORDER BY n.nspname,c.relname,a.attnum
"""

TYPE_BY_OID = {oid: kind for kind, oids in PG_TYPES.items() for oid in oids if kind != "DECIMAL"}


def mapped_type(oid: int, source_type: str) -> str | None:
    if oid == 1700:
        matched = re.fullmatch(r"numeric\((\d+),(\d+)\)", source_type)
        if matched:
            precision, scale = (int(part) for part in matched.groups())
            if 0 <= scale <= precision <= 38:
                return f"DECIMAL({precision},{scale})"
        return None
    return TYPE_BY_OID.get(oid)


def discover(dsn: str, schema: str | None, table: str | None) -> dict[str, Any]:
    try:
        with psycopg.connect(
            dsn,
            row_factory=dict_row,
            connect_timeout=5,
            tcp_user_timeout=5000,
            options="-c statement_timeout=10000 -c lock_timeout=3000 -c search_path=pg_catalog",
        ) as conn:
            conn.read_only = True
            if conn.info.server_version < 150000:
                raise RunError("PostgreSQL 15 or newer is required")
            tables: dict[tuple[str, str], dict[str, Any]] = {}
            for row in conn.execute(COLUMNS, (schema, schema, table, table)):
                key = row["schema"], row["name"]
                entry = tables.setdefault(
                    key,
                    {
                        "schema": key[0],
                        "table": key[1],
                        "estimated_rows": (
                            round(row["estimated_rows"]) if row["estimated_rows"] >= 0 else None
                        ),
                        "relation_bytes": row["bytes"],
                        "primary_key": row["primary_key"],
                        "unique_keys": row["unique_keys"],
                        "columns": [],
                        "watermark_candidates": [],
                        "recommended_strategy": "FULL_REFRESH",
                    },
                )
                kind = mapped_type(row["oid"], row["source_type"])
                name = row["column_name"]
                entry["columns"].append(
                    {
                        "name": name,
                        "source_type": row["source_type"],
                        "type": kind,
                        "nullable": row["nullable"],
                    }
                )
                if not row["nullable"] and kind in {"TIMESTAMPTZ", "TIMESTAMP"}:
                    entry["watermark_candidates"].append(name)
            return {"server_version_num": conn.info.server_version, "tables": list(tables.values())}
    except (psycopg.Error, ValueError):
        raise RunError(
            "PostgreSQL discovery failed. Check host, TLS, credentials and read-only grants."
        ) from None
