"""Argument and dispatch layer for control-plane operations."""

from __future__ import annotations

import argparse
from pathlib import Path
from uuid import UUID

from .metadata import activate, connect, import_revision, load_revision, migrate
from .orchestration import execute, history, reconcile


def add_commands(commands: argparse._SubParsersAction, positive) -> None:
    metadata = commands.add_parser("metadata")
    operations = metadata.add_subparsers(dest="metadata_command", required=True)
    operations.add_parser("init")
    for name in ("import", "validate", "activate", "plan", "run", "reconcile", "history"):
        command = operations.add_parser(name)
        command.add_argument("--pipeline", default="default")
        if name == "import":
            command.add_argument("file", type=Path)
            command.add_argument("--pipeline-options", type=Path)
        if name in {"validate", "activate", "plan"}:
            command.add_argument("--revision", type=UUID, required=name == "activate")
        if name in {"run", "reconcile"}:
            command.add_argument("--request-key", required=True)
        if name == "history":
            command.add_argument("--limit", type=positive, default=20)


def dispatch(args: argparse.Namespace) -> tuple[int, dict]:
    with connect() as pg:
        command = args.metadata_command
        if command == "init":
            return 0, {"status": "initialized", "migrations": migrate(pg)}
        if command == "import":
            revision = import_revision(pg, args.file, args.pipeline, args.pipeline_options)
            return 0, {"status": "imported", "revision_id": revision}
        if command == "activate":
            revision = activate(pg, args.pipeline, args.revision)
            return 0, {"status": "active", "revision_id": revision}
        if command in {"validate", "plan"}:
            revision, plan = load_revision(pg, args.pipeline, args.revision)
            if command == "validate":
                return 0, {"status": "valid", "revision_id": revision}
            return 0, {
                "revision_id": revision,
                "order": plan.order,
                "datasets": [
                    {
                        "id": key,
                        "layer": plan.datasets[key].layer,
                        "table": plan.datasets[key].table,
                        "depends_on": plan.datasets[key].depends_on,
                    }
                    for key in plan.order
                ],
            }
        if command == "history":
            return 0, {"runs": history(pg, args.pipeline, args.limit)}
        operation = execute if command == "run" else reconcile
        outcome = operation(pg, args.pipeline, args.request_key)
        exit_code = {"SUCCESS": 0, "FAILED": 3}.get(outcome["state"], 5)
        return exit_code, outcome
