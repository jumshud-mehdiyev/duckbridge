"""Optional PostgreSQL catalog management for the pinned local-file DuckDB FDW."""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from time import monotonic
from uuid import UUID, uuid4

import duckdb
import psycopg
from psycopg import sql
from psycopg.rows import dict_row

from .config import Plan
from .metadata import Connection, PipelineOptions, ServingMapping, ServingTarget
from .serving_contract import (
    Signature,
    canonical,
    compatible,
    digest,
    native_signature,
    pg_type,
    protect,
)
from .storage import RunError, current_catalog

MARKER = "duckbridge serving v1\n"
DDL_LOCK = 912708023


@dataclass(frozen=True)
class GoldTable:
    columns: Signature
    run_id: str


type GoldSnapshot = dict[str, GoldTable]


def table_names(plan: Plan, options: PipelineOptions) -> set[str]:
    return {plan.datasets[m.dataset].table for m in options.serving}


def reserve(db: duckdb.DuckDBPyConnection, plan: Plan, options: PipelineOptions) -> None:
    """Reserve native schemas within publication or a manual registration transaction."""
    names = table_names(plan, options)
    protect(db, names, register=names)


def read_published(
    db: duckdb.DuckDBPyConnection, plan: Plan, options: PipelineOptions, run_id: str | None = None
) -> GoldSnapshot:
    names = table_names(plan, options)
    catalog = current_catalog(db)
    current = dict(
        db.execute(
            f"SELECT target_table,run_id FROM {catalog}.ops.publications WHERE layer='gold'"
        ).fetchall()
    )
    if not names <= current.keys():
        raise RunError("serving_gold_not_published")
    if run_id is not None and any(current[name] != run_id for name in names):
        raise RunError("serving_publication_superseded")
    return {name: GoldTable(native_signature(db, name), current[name]) for name in sorted(names)}


def connect_target(target: ServingTarget) -> Connection:
    if not (dsn := os.environ.get(target.dsn_env)):
        raise RunError("serving_dsn_missing")
    return psycopg.connect(
        dsn,
        autocommit=True,
        row_factory=dict_row,
        connect_timeout=5,
        tcp_user_timeout=5000,
        options="-c statement_timeout=15000 -c lock_timeout=5000 -c timezone=UTC -c search_path=pg_catalog",
    )


def check_target(pg: Connection, target: ServingTarget) -> None:
    extension = pg.execute("""
        SELECT e.extversion,n.nspname
        FROM pg_extension e JOIN pg_namespace n ON n.oid=e.extnamespace
        WHERE e.extname='duckdb_fdw'
    """).fetchone()
    if pg.info.server_version // 10000 != 15 or not extension or extension["extversion"] != "2.0.2":
        raise RunError("serving_postgres_or_fdw_version")
    schema = sql.Identifier(extension["nspname"])
    # Query the loaded library. The administrator is responsible for artifact and OS verification.
    fingerprint = pg.execute(
        sql.SQL("SELECT {}.duckdb_fdw_runtime_fingerprint() AS value").format(schema)
    ).fetchone()
    assert fingerprint is not None
    runtime = fingerprint["value"]
    if (
        runtime["duckdb_version"] != "v2.0.1"
        or runtime["peer_loaded"]
        or runtime["source_unproven"]
    ):
        raise RunError("serving_libduckdb_version")
    pg.execute("SET LOCAL duckdb_fdw.keep_connection = off")
    role = pg.execute(
        """
        SELECT rolcanlogin,rolsuper,rolcreaterole,rolcreatedb,rolreplication,rolbypassrls,
               EXISTS (
                 SELECT 1 FROM pg_roles p
                 WHERE p.rolname IN ('pg_read_server_files','pg_write_server_files',
                   'pg_execute_server_program','pg_read_all_data','pg_write_all_data')
                   AND pg_has_role(r.oid,p.oid,'MEMBER')
               ) AS elevated
        FROM pg_roles r WHERE rolname=%s
    """,
        [target.reader_role],
    ).fetchone()
    if not role or any(role.values()):
        raise RunError("serving_reader_role_unsafe")
    privileges = pg.execute(
        """
        SELECT bool_or(has_function_privilege(%s,p.oid,'EXECUTE')) AS unsafe
        FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace
        WHERE n.nspname=%s AND p.proname IN ('duckdb_execute','duckdb_create_s3_secret')
    """,
        [target.reader_role, extension["nspname"]],
    ).fetchone()
    if not privileges or privileges["unsafe"] is not False:
        raise RunError("serving_reader_function_privilege")


def check_server(pg: Connection, target: ServingTarget, mapping: ServingMapping) -> None:
    server = pg.execute(
        """
        SELECT f.fdwname, s.srvoptions,
               has_server_privilege(%s,s.oid,'USAGE') AS reader_usage,
               EXISTS(SELECT 1 FROM pg_user_mappings u WHERE u.srvid=s.oid) AS user_mappings
        FROM pg_foreign_server s JOIN pg_foreign_data_wrapper f ON f.oid=s.srvfdw
        WHERE s.srvname=%s
    """,
        [target.reader_role, mapping.server_ref],
    ).fetchone()
    if (
        not server
        or server["fdwname"] != "duckdb_fdw"
        or server["reader_usage"]
        or server["user_mappings"]
        or set(server["srvoptions"] or ())
        != {
            f"database={target.database_path}",
            "force_readonly=true",
        }
    ):
        raise RunError("serving_server_unsafe")
    access = pg.execute(
        """
        SELECT has_schema_privilege(%s,oid,'CREATE') AS reader_create
        FROM pg_namespace WHERE nspname=%s
    """,
        [target.reader_role, mapping.schema_name],
    ).fetchone()
    if not access or access["reader_create"]:
        raise RunError("serving_schema_unsafe")


def check_workspace(
    pg: Connection, mapping: ServingMapping, workspace_id: UUID, snapshot: GoldSnapshot
) -> None:
    # Never grant on the probe. It exists only within this uncommitted catalog transaction.
    probe = sql.Identifier(mapping.schema_name, "duckbridge_probe_" + uuid4().hex)
    pg.execute(
        sql.SQL("""
        CREATE FOREIGN TABLE {} (workspace_id text) SERVER {}
        OPTIONS ("table" 'ops.workspace_identity')
    """).format(probe, sql.Identifier(mapping.server_ref))
    )
    rows = pg.execute(sql.SQL("SELECT workspace_id FROM {} LIMIT 2").format(probe)).fetchall()
    if rows != [{"workspace_id": str(workspace_id)}]:
        raise RunError("serving_workspace_identity_mismatch")
    pg.execute(sql.SQL("DROP FOREIGN TABLE {}").format(probe))
    pg.execute(
        sql.SQL("""
        CREATE FOREIGN TABLE {} (layer text, target_table text, run_id text) SERVER {}
        OPTIONS ("table" 'ops.publications')
    """).format(probe, sql.Identifier(mapping.server_ref))
    )
    entries = pg.execute(
        sql.SQL("SELECT target_table,run_id FROM {} WHERE layer='gold'").format(probe)
    )
    published = {row["target_table"]: row["run_id"] for row in entries}
    if any(published.get(table) != gold.run_id for table, gold in snapshot.items()):
        raise RunError("serving_workspace_revision_mismatch")
    pg.execute(sql.SQL("DROP FOREIGN TABLE {}").format(probe))


def column_definition(column: tuple[str, str, bool]) -> sql.Composed:
    name, kind, nullable = column
    return sql.SQL("{} {}{}").format(
        sql.Identifier(name), sql.SQL(pg_type(kind)), sql.SQL("" if nullable else " NOT NULL")
    )


def relation_state(pg: Connection, mapping: ServingMapping) -> dict | None:
    return pg.execute(
        """
        SELECT c.oid,c.relkind,s.srvname,f.ftoptions,obj_description(c.oid,'pg_class') AS marker
        FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
        LEFT JOIN pg_foreign_table f ON f.ftrelid=c.oid
        LEFT JOIN pg_foreign_server s ON s.oid=f.ftserver
        WHERE n.nspname=%s AND c.relname=%s
    """,
        [mapping.schema_name, mapping.table_name],
    ).fetchone()


def compare_relation(pg: Connection, state: dict, expected: Signature) -> None:
    columns = pg.execute(
        """
        SELECT attname,format_type(atttypid,atttypmod) AS type,NOT attnotnull AS nullable,
               attfdwoptions, attisdropped, attgenerated, atthasdef
        FROM pg_attribute WHERE attrelid=%s AND attnum>0 ORDER BY attnum
    """,
        [state["oid"]],
    ).fetchall()
    if [tuple(c.values()) for c in columns] != [
        (name, pg_type(kind), nullable, None, False, "", False) for name, kind, nullable in expected
    ]:
        raise RunError("serving_catalog_drift")


def apply_mapping(
    pg: Connection,
    target: ServingTarget,
    mapping: ServingMapping,
    table: str,
    workspace_id: UUID,
    current: Signature,
    *,
    validate_only: bool,
) -> dict:
    relation = sql.Identifier(mapping.schema_name, mapping.table_name)
    source = "gold." + table
    provenance = {"workspace_id": str(workspace_id), "source": source}
    state = relation_state(pg, mapping)
    columns = current
    status = "UNCHANGED"
    if state is None:
        if validate_only:
            raise RunError("serving_relation_missing")
        pg.execute(
            sql.SQL('CREATE FOREIGN TABLE {} ({}) SERVER {} OPTIONS ("table" {})').format(
                relation,
                sql.SQL(", ").join(map(column_definition, columns)),
                sql.Identifier(mapping.server_ref),
                sql.Literal(source),
            )
        )
        status = "REGISTERED"
    else:
        marker = state["marker"] or ""
        if (
            not marker.startswith(MARKER)
            or state["relkind"] != "f"
            or state["srvname"] != mapping.server_ref
            or state["ftoptions"] != [f"table={source}"]
        ):
            raise RunError("serving_destination_conflict")
        try:
            recorded = json.loads(marker[len(MARKER) :])
            previous = canonical(recorded["columns"])
            valid = recorded["signature"] == digest(previous) and all(
                recorded[key] == value for key, value in provenance.items()
            )
        except (ValueError, TypeError, KeyError):
            valid = False
        if not valid:
            raise RunError("serving_destination_conflict")
        compare_relation(pg, state, previous)
        if not compatible(previous, current):
            raise RunError("serving_schema_incompatible")
        columns = previous
        if not validate_only and mapping.allow_additive and len(current) > len(previous):
            for column in current[len(previous) :]:
                pg.execute(
                    sql.SQL("ALTER FOREIGN TABLE {} ADD COLUMN {}").format(
                        relation, column_definition(column)
                    )
                )
            columns = current
            status = "ADDED_COLUMNS"
    signature = digest(columns)
    if status != "UNCHANGED":
        pg.execute(
            sql.SQL("COMMENT ON FOREIGN TABLE {} IS {}").format(
                relation,
                sql.Literal(
                    MARKER
                    + json.dumps(
                        {
                            **provenance,
                            "signature": signature,
                            "columns": columns,
                        },
                        ensure_ascii=False,
                    )
                ),
            )
        )
    if not validate_only:
        role = sql.Identifier(target.reader_role)
        pg.execute(
            sql.SQL("GRANT USAGE ON SCHEMA {} TO {}").format(
                sql.Identifier(mapping.schema_name), role
            )
        )
        pg.execute(sql.SQL("GRANT SELECT ON {} TO {}").format(relation, role))
    privileges = pg.execute(
        """
        SELECT has_schema_privilege(%s,%s,'USAGE') AS schema_usage,
               has_table_privilege(%s,c.oid,'SELECT') AS readable,
               has_table_privilege(%s,c.oid,'INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER') AS writable,
               has_any_column_privilege(%s,c.oid,'INSERT,UPDATE,REFERENCES') AS column_write
        FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
        WHERE n.nspname=%s AND c.relname=%s
    """,
        [
            target.reader_role,
            mapping.schema_name,
            target.reader_role,
            target.reader_role,
            target.reader_role,
            mapping.schema_name,
            mapping.table_name,
        ],
    ).fetchone()
    if privileges != {
        "schema_usage": True,
        "readable": True,
        "writable": False,
        "column_write": False,
    }:
        raise RunError("serving_reader_grants_invalid")
    # Fetch one projected row to verify binding, column conversion, and a live file.
    pg.execute(sql.SQL("SELECT * FROM {} LIMIT 1").format(relation)).fetchone()
    return {
        "schema": mapping.schema_name,
        "table": mapping.table_name,
        "dataset": mapping.dataset,
        "signature": signature,
        "native_signature": digest(current),
        "status": status,
    }


def refresh(
    plan: Plan,
    options: PipelineOptions,
    workspace_id: UUID,
    snapshot: GoldSnapshot,
    *,
    validate_only: bool = False,
) -> dict:
    target = options.serving_target
    if target is None:
        raise RunError("serving_target_unconfigured")
    started = monotonic()
    try:
        with connect_target(target) as pg, pg.transaction():
            check_target(pg, target)
            pg.execute("SELECT pg_advisory_xact_lock(%s)", [DDL_LOCK])
            checked = set()
            results = []
            for mapping in options.serving:
                check_server(pg, target, mapping)
                if mapping.server_ref not in checked:
                    check_workspace(pg, mapping, workspace_id, snapshot)
                    checked.add(mapping.server_ref)
                table = plan.datasets[mapping.dataset].table
                result = apply_mapping(
                    pg,
                    target,
                    mapping,
                    table,
                    workspace_id,
                    snapshot[table].columns,
                    validate_only=validate_only,
                )
                results.append({**result, "publication_run": snapshot[table].run_id})
    except psycopg.errors.LockNotAvailable:
        raise RunError("serving_catalog_busy") from None
    except psycopg.errors.QueryCanceled:
        raise RunError("serving_statement_timeout") from None
    except psycopg.Error:
        raise RunError("serving_database_error") from None
    return {"mappings": results, "duration_ms": round((monotonic() - started) * 1000)}
