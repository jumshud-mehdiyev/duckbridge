"""Argument and dispatch layer for control-plane operations."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path
from uuid import UUID

from .metadata import (
    activate,
    connect,
    import_revision,
    load_revision,
    migrate,
    revision_options,
    schedule_for,
)
from .orchestration import execute, history, reconcile, serve_current
from .worker import enqueue, observe, submit_event, work_once


def add_commands(commands: argparse._SubParsersAction, positive) -> None:
    metadata = commands.add_parser("metadata")
    operations = metadata.add_subparsers(dest="metadata_command", required=True)
    operations.add_parser("init")
    serving = operations.add_parser("serving").add_subparsers(dest="serving_command", required=True)
    for name in ("refresh", "validate"):
        command = serving.add_parser(name)
        command.add_argument("--pipeline", default="default")
        command.add_argument("--revision", type=UUID)
    worker = operations.add_parser("worker")
    worker.add_argument("--pipeline", default=None)
    submit = operations.add_parser("submit")
    submit.add_argument("--pipeline", default="default")
    submit.add_argument("--request-key", required=True)
    submit.add_argument("--correlation")
    event = operations.add_parser("event")
    event.add_argument("--pipeline", default="default")
    event.add_argument("--dependency", required=True)
    event.add_argument("--event-id", required=True)
    event.add_argument("--correlation", required=True)
    event.add_argument("--outcome", required=True, choices=("success", "failure"))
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
        if name == "reconcile":
            command.add_argument(
                "--abandon-missing-attempt",
                type=UUID,
                metavar="RUN_ID",
                help="Attest that the matching uncertain legacy attempt never published",
            )
        if name == "history":
            command.add_argument("--limit", type=positive, default=20)


def dispatch(args: argparse.Namespace) -> tuple[int, dict]:
    with connect() as pg:
        command = args.metadata_command
        if command == "init":
            return 0, {"status": "initialized", "migrations": migrate(pg)}
        if command == "serving":
            result = serve_current(
                pg, args.pipeline, args.revision, validate_only=args.serving_command == "validate"
            )
            return 0, result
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
                "serving": [m.model_dump() for m in revision_options(pg, revision).serving],
                "schedule": schedule_for(pg, revision).model_dump(),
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
        if command == "submit":
            return 0, enqueue(pg, args.pipeline, args.request_key, args.correlation)
        if command == "event":
            return 0, submit_event(
                pg,
                args.pipeline,
                args.dependency,
                args.event_id,
                args.correlation,
                args.outcome == "success",
            )
        if command == "worker":
            outcome = work_once(pg, args.pipeline)
        elif command == "run":
            outcome = execute(
                pg,
                args.pipeline,
                args.request_key,
                observer=lambda execution: observe(pg, execution),
            )
        else:
            outcome = reconcile(
                pg,
                args.pipeline,
                args.request_key,
                abandon_missing_attempt=args.abandon_missing_attempt,
            )
        exit_code = {"SUCCESS": 0, "IDLE": 0, "FAILED": 3}.get(outcome["state"], 5)
        return exit_code, outcome


def worker_main() -> int:
    from .cli import main

    return main(["metadata", "worker", *sys.argv[1:]])
