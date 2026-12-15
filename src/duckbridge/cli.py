from __future__ import annotations

import argparse
import json
from pathlib import Path

import duckdb
import psycopg

from .config import ConfigError, load_config
from .metadata_cli import add_commands, dispatch
from .runner import run
from .storage import BusyError, RunError, history, initialize, writer


def positive(value: str) -> int:
    parsed = int(value)
    if parsed < 1:
        raise argparse.ArgumentTypeError("limit must be positive")
    return parsed


def emit(**payload: object) -> None:
    print(json.dumps(payload, default=str, sort_keys=True))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="duckbridge")
    parser.add_argument("--config", type=Path)
    commands = parser.add_subparsers(dest="command", required=True)
    config = commands.add_parser("config")
    config.add_subparsers(dest="config_command", required=True).add_parser("validate")
    for name in ("plan", "init", "run"):
        commands.add_parser(name)
    commands.add_parser("history").add_argument("--limit", type=positive, default=20)
    add_commands(commands, positive)
    args = parser.parse_args(argv)
    if args.command != "metadata" and args.config is None:
        parser.error("--config is required for standalone commands")
    if args.command == "metadata" and args.config is not None:
        parser.error("use metadata import to load a YAML configuration")
    try:
        if args.command == "metadata":
            exit_code, outcome = dispatch(args)
            emit(**outcome)
            return exit_code
        plan = load_config(args.config)
        if args.command == "config":
            emit(status="valid", version=1)
        elif args.command == "plan":
            emit(
                order=list(plan.order),
                datasets=[
                    {
                        "id": key,
                        "layer": plan.datasets[key].layer,
                        "table": plan.datasets[key].table,
                        "depends_on": plan.datasets[key].depends_on,
                    }
                    for key in plan.order
                ],
            )
        elif args.command == "init":
            with writer(plan) as db:
                initialize(db)
            emit(status="initialized")
        elif args.command == "run":
            emit(status="succeeded", run_id=run(plan))
        else:
            emit(runs=history(plan, args.limit))
    except KeyboardInterrupt:
        emit(status="cancelled", diagnostic="run_cancelled")
        return 130
    except ConfigError as exc:
        emit(status="invalid_config", diagnostic=str(exc))
        return 2
    except BusyError as exc:
        emit(status="busy", category=exc.category, retries=exc.retries, elapsed_ms=exc.elapsed_ms)
        return 4
    except psycopg.Error:
        emit(status="failed", diagnostic="metadata_database_error")
        return 3
    except RunError as exc:
        if str(exc) == "metadata_workspace_busy":
            emit(status="busy", category="metadata_workspace")
            return 4
        emit(status="failed", diagnostic=str(exc))
        return 3
    except (OSError, duckdb.Error, ValueError):
        emit(status="failed", diagnostic="workspace_error")
        return 3
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
