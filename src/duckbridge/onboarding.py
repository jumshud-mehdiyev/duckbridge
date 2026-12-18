"""Local setup and operator commands layered on the existing runner."""

from __future__ import annotations

import argparse
import getpass
import hashlib
import json
import os
import re
import shlex
import shutil
import stat
import subprocess
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from typing import Any
from uuid import UUID

import duckdb
import psycopg
import yaml
from psycopg import sql
from psycopg.conninfo import make_conninfo

from .config import Config, Plan, compile_config, load_config
from .discovery import discover
from .host import inspect_host
from .metadata import activate, connect, import_revision, migrate
from .storage import RunError, initialize, writer

SECRET_ENV = "DUCKBRIDGE_SETUP_DSN"
SECRET_FILE = ".duckbridge-secrets.json"


def account_root() -> Path:
    return Path(os.environ.get("XDG_CONFIG_HOME", Path.home() / ".config")) / "duckbridge"


def write_new(path: Path, contents: str) -> None:
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as stream:
        stream.write(contents)


@contextmanager
def scoped_secret(config: Path, plan: Plan) -> Iterator[None]:
    file = config.parent / SECRET_FILE
    if SECRET_ENV in os.environ or all(s.dsn_env != SECRET_ENV for s in plan.sources.values()):
        yield
        return
    try:
        fd = os.open(file, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        yield
        return
    except OSError:
        raise RunError("Could not safely open the local source credentials") from None
    with os.fdopen(fd, encoding="utf-8") as stream:
        info = os.fstat(stream.fileno())
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_uid != os.getuid()
            or info.st_mode & 0o077
            or info.st_size > 16384
        ):
            raise RunError("Local source credentials must be a private file owned by this account")
        try:
            secret = json.load(stream)[SECRET_ENV]
            if not isinstance(secret, str) or not secret:
                raise ValueError
        except (TypeError, ValueError, KeyError):
            raise RunError("Invalid local source credentials") from None
    os.environ[SECRET_ENV] = secret
    try:
        yield
    finally:
        os.environ.pop(SECRET_ENV, None)


def source_dsn(args: argparse.Namespace) -> str:
    if args.dsn_env:
        dsn = os.environ.get(args.dsn_env)
        if not dsn:
            raise RunError("Set the source DSN environment variable before running this command")
        return dsn
    if args.yes or args.dry_run and not os.isatty(0):
        raise RunError("Unattended setup requires --dsn-env NAME")
    if not os.isatty(0):
        raise RunError("Use a terminal or supply --dsn-env NAME")
    host = input("PostgreSQL host [localhost]: ").strip() or "localhost"
    port = input("PostgreSQL port [5432]: ").strip() or "5432"
    name = input("Database [postgres]: ").strip() or "postgres"
    user = input("Read-only PostgreSQL user: ").strip()
    if not user:
        raise RunError("A read-only PostgreSQL login is required")
    password = getpass.getpass("Password (hidden): ")
    return make_conninfo(
        host=host, port=port, dbname=name, user=user, password=password, sslmode=args.sslmode
    )


def select_tables(
    inventory: list[dict[str, Any]], requested: list[list[str]] | None, *, interactive: bool
) -> list[dict[str, Any]]:
    if requested:
        selected = [row for row in inventory if [row["schema"], row["table"]] in requested]
        if len(selected) != len({tuple(item) for item in requested}):
            raise RunError("A requested table is missing or inaccessible to this source role")
        return selected
    if not inventory:
        raise RunError("No readable tables found")
    if not interactive:
        if len(inventory) == 1:
            return inventory
        raise RunError("Select one or more tables with --table SCHEMA TABLE")
    if len(inventory) == 1:
        return inventory
    for number, row in enumerate(inventory, start=1):
        suffix = " (has unsupported types)" if any(not c["type"] for c in row["columns"]) else ""
        print(f"{number}. {row['schema']}.{row['table']}{suffix}")
    answer = input("Table numbers separated by spaces: ").split()
    try:
        positions = sorted({int(item) for item in answer})
        if not positions or positions[0] < 1 or positions[-1] > len(inventory):
            raise ValueError
    except ValueError:
        raise RunError("Enter valid table numbers") from None
    return [inventory[position - 1] for position in positions]


def config_for(
    tables: list[dict[str, Any]], resources: dict[str, int], env_name: str, *, supported_only: bool
) -> dict[str, Any]:
    datasets: list[dict[str, Any]] = []
    for row in tables:
        if not supported_only and any(not c["type"] for c in row["columns"]):
            raise RunError(
                "Unsupported column types. Use a source-owned projection or explicitly "
                "select --supported-columns-only to omit them."
            )
        columns = [
            {"source": c["name"], "target": c["name"], "type": c["type"], "nullable": c["nullable"]}
            for c in row["columns"]
            if c["type"]
        ]
        if not columns:
            raise RunError("Selected table has no supported columns")
        base = f"{row['schema']}_{row['table']}".lower()
        stem = re.sub("[^a-z0-9_]", "_", base)[:42]
        suffix = hashlib.sha256(json.dumps([row["schema"], row["table"]]).encode()).hexdigest()[:10]
        target = f"src_{stem}_{suffix}"
        datasets.append(
            {
                "id": target,
                "layer": "raw",
                "table": target,
                "extract": {
                    "connection": "source",
                    "schema_name": row["schema"],
                    "table": row["table"],
                    "engine": "psycopg",
                    "load_type": "FULL_REFRESH",
                    "count_mode": "NONE",
                },
                "columns": columns,
            }
        )
    return {
        "version": 1,
        "workspace": {
            "path": "state/analytics.duckdb",
            **{key: value for key, value in resources.items() if key != "batch_size"},
        },
        "sources": [
            {
                "id": "source",
                "dsn_env": env_name,
                "batch_size": resources["batch_size"],
                "connection_limit": 1,
            }
        ],
        "datasets": datasets,
    }


def guarded_resources(
    host: dict[str, Any], args: argparse.Namespace, tables: list[dict[str, Any]]
) -> dict[str, int]:
    values = dict(host["recommended"])
    for setting in ("memory_mb", "threads", "spill_mb", "batch_size"):
        override = getattr(args, setting)
        if override is not None:
            values[setting] = override
    if not 32 <= values["memory_mb"] <= host["memory_available_mib"] // 2:
        raise RunError("DuckDB memory setting exceeds half the currently available memory")
    if not 1 <= values["threads"] <= host["effective_cpus"]:
        raise RunError("Thread setting exceeds the effective CPU limit")
    # This is a preflight allowance, not a storage quota or a forecast of compressed output.
    if host["disk_free_mib"] < 256 + values["spill_mb"] + (
        3 * sum(t["relation_bytes"] for t in tables) // 2**20
    ):
        raise RunError("Insufficient disk for source-size allowance, spill and 256 MiB reserve")
    return values


def configure_incremental(
    config: dict[str, Any], tables: list[dict[str, Any]], args: argparse.Namespace, dsn: str
) -> None:
    if len(tables) != 1 or not args.source_identity or not args.start_at:
        raise RunError("Incremental setup requires one table, --source-identity and --start-at")
    row = tables[0]
    columns = {column["target"]: column for column in config["datasets"][0]["columns"]}
    watermark = args.watermark
    if (
        watermark not in columns
        or columns[watermark]["type"] != "TIMESTAMPTZ"
        or columns[watermark]["nullable"]
    ):
        raise RunError("Select a non-null TIMESTAMPTZ watermark from discovery")
    keys = row["primary_key"]
    if not keys or any(key not in columns for key in keys):
        raise RunError("Guided incremental setup requires a mapped primary key")
    try:
        expected = UUID(args.source_identity)
        with psycopg.connect(
            dsn,
            connect_timeout=5,
            tcp_user_timeout=5000,
            options="-c statement_timeout=5000 -c search_path=pg_catalog",
        ) as conn:
            conn.read_only = True
            identities = conn.execute(
                "SELECT source_id FROM duckbridge_source.identity WHERE singleton IS TRUE LIMIT 2"
            ).fetchall()
    except (ValueError, psycopg.Error):
        raise RunError(
            "Source identity verification failed. Ask the source owner to verify it."
        ) from None
    if identities != [(expected,)]:
        raise RunError("Source identity does not match the independently supplied UUID")
    config["sources"][0]["expected_identity"] = str(expected)
    config["datasets"][0]["extract"].update(
        load_type="INCREMENTAL",
        incremental={
            "keys": keys,
            "watermark": watermark,
            "start_at": args.start_at,
            "lookback_days": args.lookback_days,
        },
    )


def activate_user_schedule(workspace: Path, at: str) -> None:
    import pwd

    files = schedule_files(workspace / "duckbridge.yaml", "systemd", at=at)
    executable = shutil.which("systemctl")
    if executable is None:
        raise RunError("No systemd user manager. Use the generated template or manual runs.")
    tag = hashlib.sha256(os.fsencode(workspace)).hexdigest()[:12]
    name = f"duckbridge-{tag}"
    files["duckbridge.timer"] = files["duckbridge.timer"].replace(
        "[Timer]\n", f"[Timer]\nUnit={name}.service\n"
    )
    print(
        f"Activate {name}.timer as {pwd.getpwuid(os.getuid()).pw_name}, daily at {at} local time?"
    )
    for filename, body in files.items():
        print(f"{name}{Path(filename).suffix}\n{body}")
    if input("Enable this timer? [y/N]: ").strip().lower() != "y":
        return
    units = account_root().parent / "systemd/user"
    units.mkdir(mode=0o700, parents=True, exist_ok=True)
    created: list[Path] = []
    try:
        for filename, body in files.items():
            path = units / f"{name}{Path(filename).suffix}"
            write_new(path, body)
            created.append(path)
        for command in (["daemon-reload"], ["enable", "--now", f"{name}.timer"]):
            subprocess.run([executable, "--user", *command], check=True, timeout=15)
    except (OSError, subprocess.SubprocessError):
        if len(created) == len(files):
            try:
                subprocess.run(
                    [executable, "--user", "disable", "--now", f"{name}.timer"],
                    check=True,
                    timeout=15,
                )
            except (OSError, subprocess.SubprocessError):
                raise RunError(
                    f"Timer activation is uncertain. Inspect {name}.timer before retrying."
                ) from None
        for path in created:
            path.unlink()
        raise RunError(
            "Timer activation failed. Check the systemd user manager or run manually."
        ) from None


def setup(args: argparse.Namespace) -> dict[str, Any]:
    interactive = not args.yes and os.isatty(0)
    if not interactive and not args.dry_run and not args.yes:
        raise RunError("Use --yes to confirm unattended setup")
    workspace = args.workspace
    if workspace is None:
        default = account_root() / "workspace"
        answer = input(f"New workspace directory [{default}]: ").strip() if interactive else ""
        workspace = Path(answer).expanduser() if answer else default
    workspace = workspace.absolute()
    if workspace.exists() or workspace.is_symlink():
        raise RunError("Workspace directory already exists. Choose a new directory.")
    if args.environment_only and not args.dsn_env:
        raise RunError("--environment-only requires --dsn-env NAME")
    if interactive and args.advanced:
        if not args.metadata_init and os.environ.get("DUCKBRIDGE_METADATA_DSN"):
            args.metadata_init = (
                input("Include configured metadata migration? [y/N]: ").lower() == "y"
            )
        if not args.probe_fdw and os.environ.get("DUCKBRIDGE_FDW_DSN"):
            args.probe_fdw = input("Check the configured Gold FDW endpoint? [y/N]: ").lower() == "y"
    if (
        interactive
        and args.advanced
        and args.environment_only
        and not args.metadata_activate
        and os.environ.get("DUCKBRIDGE_METADATA_DSN")
    ):
        args.metadata_activate = (
            input("Import and activate for metadata pipeline [skip]: ").strip() or None
        )
    if args.metadata_init and not args.advanced:
        raise RunError("Metadata initialization requires --advanced and explicit confirmation")
    if args.metadata_init and not os.environ.get("DUCKBRIDGE_METADATA_DSN"):
        raise RunError("Set DUCKBRIDGE_METADATA_DSN for the approved migration role")
    dsn = source_dsn(args)
    found = discover(dsn, args.schema, None)
    tables = select_tables(found["tables"], args.table, interactive=interactive)
    host = inspect_host(workspace)
    if host["filesystem"] in {"nfs", "nfs4", "cifs", "smb3"}:
        raise RunError("Choose a local volume for the DuckDB workspace")
    if (host["system"], host["architecture"]) != ("Linux", "x86_64"):
        raise RunError("The prepared installer supports Linux amd64")
    resources = guarded_resources(host, args, tables)
    config = config_for(
        tables,
        resources,
        args.dsn_env if args.environment_only else SECRET_ENV,
        supported_only=args.supported_columns_only,
    )
    compile_config(Config.model_validate(config), workspace, "setup")
    if interactive and args.advanced and not args.watermark and len(tables) == 1:
        if (
            input("Configure incremental extraction with a source-owner contract? [y/N]: ")
            .strip()
            .lower()
            == "y"
        ):
            print(
                "Use a non-null TIMESTAMPTZ that advances on every insert/update. Deletes are ignored."
            )
            args.watermark = input(f"Watermark from {tables[0]['watermark_candidates']}: ").strip()
            args.source_identity = input("Source-owner verified identity UUID: ").strip()
            args.start_at = input("Inclusive initial timestamp with time zone: ").strip()
    if args.watermark or args.source_identity or args.start_at:
        if not args.advanced or not args.watermark:
            raise RunError("Use --advanced and explicitly select and approve --watermark")
        configure_incremental(config, tables, args, dsn)
    if args.metadata_activate and (
        not args.advanced
        or not args.environment_only
        or not os.environ.get("DUCKBRIDGE_METADATA_DSN")
    ):
        raise RunError(
            "Activation needs --advanced, --environment-only and an approved metadata DSN"
        )
    if args.first_run and not interactive:
        raise RunError("Use a terminal for first-run confirmation, or run the CLI separately")
    if args.activate_schedule and (not interactive or args.environment_only):
        raise RunError("User timer activation needs a terminal and local runtime credentials")
    if args.native_artifact:
        if not args.advanced or not args.native_sha256:
            raise RunError("Use --advanced and supply a trusted --native-sha256 for the artifact")
        try:
            with os.fdopen(
                os.open(args.native_artifact, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb"
            ) as stream:
                info = os.fstat(stream.fileno())
                if not stat.S_ISREG(info.st_mode) or info.st_size > 128 * 2**20:
                    raise OSError
                if hashlib.file_digest(stream, "sha256").hexdigest() != args.native_sha256:
                    raise RunError("Native scanner integrity check failed")
        except OSError:
            raise RunError("Could not read a bounded regular scanner artifact") from None
    schedule = args.schedule
    if interactive and args.advanced and schedule is None:
        schedule = input("Schedule template [none/systemd/cron]: ").strip().lower() or None
        if schedule == "none":
            schedule = None
        if schedule not in {None, "cron", "systemd"}:
            raise RunError("Choose none, systemd or cron")
    preview = {
        "config_path": str(workspace / "duckbridge.yaml"),
        "source": {"server_version_num": found["server_version_num"], "tables": len(tables)},
        "resources": resources,
        "strategy": "psycopg incremental upsert"
        if args.watermark
        else "standard psycopg full refresh",
        "metadata_activation": args.metadata_activate,
        "native_scanner": "digest verified; deployment qualification required"
        if args.native_artifact
        else "not checked",
        "fdw_guidance": "See docs/SERVING.md for approved mapping registration and rollback.",
        "host": host,
        "metadata_migration_requested": args.metadata_init,
        "credential_storage": "environment" if args.environment_only else "private_local_file",
        "schedule_template": schedule,
        "fdw": fdw_status() if args.advanced and args.probe_fdw else "manual qualification",
    }
    if args.dry_run:
        return {"status": "dry_run", **preview, "config": config}
    if interactive:
        print(json.dumps(preview, indent=2, sort_keys=True))
        for row in config["datasets"]:
            print(f"{row['extract']['schema_name']}.{row['extract']['table']} → raw.{row['table']}")
        if input("Create this workspace and apply the selected actions? [y/N]: ").lower() != "y":
            return {"status": "cancelled"}
    workspace.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    workspace.mkdir(mode=0o700)
    try:
        write_new(workspace / "duckbridge.yaml", yaml.safe_dump(config, sort_keys=False))
        if not args.environment_only:
            write_new(workspace / SECRET_FILE, json.dumps({SECRET_ENV: dsn}) + "\n")
        plan = compile_config(Config.model_validate(config), workspace, "setup")
        with writer(plan) as db:
            initialize(db)
        if schedule:
            for name, contents in schedule_files(
                workspace / "duckbridge.yaml", schedule, at=args.at
            ).items():
                write_new(workspace / name, contents)
    except BaseException:
        shutil.rmtree(workspace)
        raise
    if args.metadata_init or args.metadata_activate:
        try:
            with connect() as pg:
                if args.metadata_init:
                    migrate(pg)
                if args.metadata_activate:
                    revision = import_revision(
                        pg, workspace / "duckbridge.yaml", args.metadata_activate, None
                    )
                    activate(pg, args.metadata_activate, revision)
                    preview["revision_id"] = str(revision)
        except psycopg.Error:
            raise RunError(
                "Workspace initialized. Metadata setup failed. Check the migration role and DSN."
            ) from None
    if args.first_run:
        from .runner import run

        config_path = workspace / "duckbridge.yaml"
        if input("Run the first extraction now? [y/N]: ").strip().lower() == "y":
            plan = load_config(config_path)
            with scoped_secret(config_path, plan):
                preview["first_extraction"] = run(plan)
    if args.activate_schedule:
        answer = input(f"Daily systemd user schedule time [{args.at}], or 'skip': ").strip()
        if answer != "skip":
            activate_user_schedule(workspace, answer or args.at)
    return {"status": "initialized", **preview}


def discover_command(args: argparse.Namespace) -> dict[str, Any]:
    dsn = source_dsn(args)
    result = discover(
        dsn, args.schema, args.table[0][1] if args.table and len(args.table) == 1 else None
    )
    if args.table or args.output:
        tables = select_tables(result["tables"], args.table, interactive=False)
        config = config_for(
            tables,
            inspect_host(Path.cwd())["recommended"],
            args.dsn_env or SECRET_ENV,
            supported_only=args.supported_columns_only,
        )
        compile_config(Config.model_validate(config), Path.cwd(), "discovery")
        result["config"] = config
        if args.output and not args.dry_run:
            write_new(args.output, yaml.safe_dump(config, sort_keys=False))
    return result


def fdw_status() -> dict[str, str | None]:
    dsn = os.environ.get("DUCKBRIDGE_TEST_FDW_DSN") or os.environ.get("DUCKBRIDGE_FDW_DSN")
    if not dsn:
        return {"status": "not_probed", "version": None}
    try:
        with psycopg.connect(
            dsn, connect_timeout=5, tcp_user_timeout=5000, options="-c statement_timeout=5000"
        ) as conn:
            conn.read_only = True
            entry = conn.execute("""
                SELECT extversion,nspname FROM pg_catalog.pg_extension
                JOIN pg_catalog.pg_namespace n ON n.oid=extnamespace
                WHERE extname='duckdb_fdw'
            """).fetchone()
            if not entry:
                return {"status": "missing", "version": None}
            if conn.info.server_version // 10000 != 15 or entry[0] != "2.0.2":
                return {"status": "version_mismatch", "version": entry[0]}
            try:
                row = conn.execute(
                    sql.SQL("SELECT {}.duckdb_fdw_runtime_fingerprint()").format(
                        sql.Identifier(entry[1])
                    )
                ).fetchone()
            except psycopg.Error:
                return {"status": "runtime_unverified", "version": entry[0]}
            runtime = row[0] if row and isinstance(row[0], dict) else {}
            matches = (
                runtime.get("duckdb_version") == "v2.0.1"
                and runtime.get("peer_loaded") is False
                and runtime.get("source_unproven") is False
            )
            return {
                "status": "versions_match_serving_checks_required"
                if matches
                else "runtime_unverified",
                "version": entry[0],
            }
    except (psycopg.Error, ValueError):
        return {"status": "unreachable", "version": None}


def doctor(config: Path | None, plan: Plan | None, *, probe_fdw: bool) -> dict[str, Any]:
    try:
        installed = version("duckbridge-etl")
    except PackageNotFoundError:
        installed = None
    info: dict[str, Any] = {
        "status": "checked",
        "host": inspect_host(plan.path if plan else account_root()),
        "installed_version": installed,
        "executable": shutil.which("duckbridge"),
        "default_workspace_exists": (account_root() / "workspace/duckbridge.yaml").is_file(),
        "duckdb": duckdb.__version__,
        "sources": [],
        "native_scanner": "not_configured",
        "fdw": fdw_status() if probe_fdw else {"status": "not_probed"},
    }
    if config and plan:
        with scoped_secret(config, plan):
            for source in plan.sources.values():
                dsn = os.environ.get(source.dsn_env)
                try:
                    if not dsn:
                        raise RunError("source_credentials_missing")
                    with psycopg.connect(
                        dsn,
                        connect_timeout=5,
                        tcp_user_timeout=5000,
                        options="-c statement_timeout=5000",
                    ) as conn:
                        conn.read_only = True
                        server = conn.info.server_version
                        info["sources"].append(
                            {
                                "id": source.id,
                                "server_version_num": server,
                                "status": "reachable"
                                if server >= 150000
                                else "unsupported_version",
                            }
                        )
                except (psycopg.Error, RunError, ValueError):
                    info["sources"].append(
                        {"id": source.id, "status": "unreachable" if dsn else "credentials_missing"}
                    )
        if plan.postgres_extension:
            path = Path(plan.postgres_extension.path)
            try:
                fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
                with os.fdopen(fd, "rb") as stream:
                    file_info = os.fstat(stream.fileno())
                    if not stat.S_ISREG(file_info.st_mode) or file_info.st_size > 128 * 2**20:
                        raise OSError("not a bounded regular artifact")
                    match = hashlib.file_digest(stream, "sha256").hexdigest()
                info["native_scanner"] = (
                    "digest_matches_qualification_required"
                    if match == plan.postgres_extension.sha256
                    else "digest_mismatch"
                )
            except OSError:
                info["native_scanner"] = "unreadable"
    return info


def schedule_files(
    config: Path, kind: str, user: str | None = None, *, at: str = "02:00"
) -> dict[str, str]:
    if not re.fullmatch(r"(?:[01][0-9]|2[0-3]):[0-5][0-9]", at):
        raise RunError("Choose a local time in HH:MM format")
    hour, minute = (int(part) for part in at.split(":"))
    launcher = Path(sys.argv[0]).absolute()
    executable = (
        str(launcher)
        if launcher.name == "duckbridge" and launcher.is_file()
        else shutil.which("duckbridge")
    )
    if executable is None:
        raise RunError(
            "Install DuckBridge and put its bin directory on PATH before exporting schedules"
        )
    command = [str(Path(executable).absolute()), "--config", str(config.absolute()), "run"]
    if any(re.search(r"[\x00-\x1f\x7f]", part) for part in command):
        raise RunError("Schedule paths cannot contain control characters")
    if kind == "cron":
        if user:
            raise RunError("Install the cron template under the intended service account")
        line = shlex.join(command).replace("%", r"\%")
        return {
            "duckbridge.cron": f"# Daily local time. Install only after review.\n{minute} {hour} * * * {line}\n"
        }
    if user is not None:
        import pwd

        try:
            if not re.fullmatch(r"[a-z_][a-z0-9_-]*", user) or pwd.getpwnam(user).pw_uid == 0:
                raise ValueError
        except (KeyError, ValueError):
            raise RunError("A system service requires an existing non-root Linux account") from None
    escaped = " ".join(json.dumps(part.replace("%", "%%"), ensure_ascii=False) for part in command)
    service = "[Unit]\nDescription=DuckBridge batch extraction\n[Service]\nType=oneshot\nUMask=0077\nNoNewPrivileges=true\n"
    if user:
        service += f"User={user}\n"
    return {
        "duckbridge.service": f"{service}ExecStart=:{escaped}\n",
        "duckbridge.timer": (
            "[Unit]\nDescription=Daily DuckBridge extraction\n"
            f"[Timer]\nOnCalendar=*-*-* {at}:00\nPersistent=true\n"
            "[Install]\nWantedBy=timers.target\n"
        ),
    }


def add_operator_commands(commands: argparse._SubParsersAction, positive) -> None:
    setup_parser = commands.add_parser(
        "setup", help="Discover and initialize a new local workspace"
    )
    discovery = commands.add_parser(
        "discover", help="Inspect read-only PostgreSQL catalog metadata"
    )
    for parser in (setup_parser, discovery):
        parser.add_argument("--dsn-env", metavar="NAME")
        parser.add_argument(
            "--sslmode", default="verify-full", choices=["verify-full", "require", "disable"]
        )
        parser.add_argument("--schema")
        parser.add_argument("--table", action="append", nargs=2, metavar=("SCHEMA", "TABLE"))
        parser.add_argument("--dry-run", action="store_true")
        parser.add_argument("--yes", action="store_true")
        parser.add_argument("--supported-columns-only", action="store_true")
    discovery.add_argument("--output", type=Path)
    setup_parser.add_argument("--workspace", type=Path)
    setup_parser.add_argument("--advanced", action="store_true")
    setup_parser.add_argument("--environment-only", action="store_true")
    setup_parser.add_argument("--first-run", action="store_true")
    setup_parser.add_argument("--metadata-init", action="store_true")
    setup_parser.add_argument("--metadata-activate", metavar="PIPELINE")
    setup_parser.add_argument(
        "--watermark", help="Approve this source timestamp as the upsert watermark"
    )
    setup_parser.add_argument("--source-identity", metavar="UUID")
    setup_parser.add_argument("--lookback-days", type=int, default=1)
    setup_parser.add_argument("--start-at", help="Inclusive initial timestamp with time zone")
    setup_parser.add_argument("--native-artifact", type=Path)
    setup_parser.add_argument("--native-sha256")
    setup_parser.add_argument(
        "--activate-schedule",
        action="store_true",
        help="Review and optionally activate a local systemd user timer",
    )
    setup_parser.add_argument("--probe-fdw", action="store_true")
    setup_parser.add_argument("--schedule", choices=("systemd", "cron"))
    setup_parser.add_argument("--at", default="02:00")
    for name in ("memory-mb", "threads", "spill-mb", "batch-size"):
        setup_parser.add_argument(f"--{name}", type=int)
    commands.add_parser("doctor").add_argument("--probe-fdw", action="store_true")
    commands.add_parser("validate")
    commands.add_parser("status")
    commands.add_parser("logs").add_argument("--limit", type=positive, default=20)
    schedule = commands.add_parser("schedule")
    schedule.add_argument("--format", choices=("systemd", "cron"), default="systemd")
    schedule.add_argument("--system-user")
    schedule.add_argument("--at", default="02:00")
    commands.add_parser("upgrade", help="Show the verified-archive upgrade procedure")
