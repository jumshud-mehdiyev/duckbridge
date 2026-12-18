"""Exercise the installed CLI against the disposable PostgreSQL fixture."""

import json
import os
import pty
import re
import select
import subprocess
import sys
import time
from pathlib import Path

import psycopg
from psycopg.conninfo import conninfo_to_dict, make_conninfo

root = Path(sys.argv[1])
dsn = os.environ["DUCKBRIDGE_SYNTHETIC_DSN"]
environment = {**os.environ, "SOURCE_DSN": dsn}
workspace = root / "workspace"
config = workspace / "duckbridge.yaml"
started = time.monotonic()
calls = 0


def execute(*args, expected=0, env=None):
    global calls
    calls += 1
    result = subprocess.run(
        ["duckbridge", *args],
        text=True,
        capture_output=True,
        timeout=30,
        env=env or environment,
    )
    assert result.returncode == expected, (args, result.returncode)
    assert dsn not in result.stdout + result.stderr
    assert "bad-password-canary" not in result.stdout + result.stderr
    return json.loads(result.stdout)


inventory = execute("discover", "--dsn-env", "SOURCE_DSN", "--schema", "synthetic", "--dry-run")
assert any(row["table"] == "orders" and row["primary_key"] == ["id"] for row in inventory["tables"])
dry = execute(
    "setup",
    "--dry-run",
    "--dsn-env",
    "SOURCE_DSN",
    "--workspace",
    str(workspace),
    "--table",
    "synthetic",
    "orders",
)
assert dry["status"] == "dry_run" and not workspace.exists()
execute(
    "setup",
    "--yes",
    "--dsn-env",
    "SOURCE_DSN",
    "--workspace",
    str(workspace),
    "--table",
    "synthetic",
    "orders",
    "--schedule",
    "systemd",
)
assert (workspace / ".duckbridge-secrets.json").stat().st_mode & 0o777 == 0o600
assert workspace.stat().st_mode & 0o777 == 0o700
assert dsn not in config.read_text()
published = execute("--config", str(config), "run", "--progress")
assert published["status"] == "succeeded"
first_raw_seconds = round(time.monotonic() - started, 3)
status = execute("--config", str(config), "status")
assert status["last_success"]["datasets"][0]["row_count"] == 36
assert execute("--config", str(config), "doctor")["sources"][0]["status"] == "reachable"
execute("--config", str(config), "validate")
assert execute("--config", str(config), "logs")["runs"]
schedule = execute("--config", str(config), "schedule", "--format", "cron", "--at", "03:15")
assert schedule["files"]["duckbridge.cron"].splitlines()[-1].startswith("15 3 ")
assert (
    execute(
        "discover",
        "--dsn-env",
        "SOURCE_DSN",
        env={**environment, "SOURCE_DSN": make_conninfo(dsn, password="bad-password-canary")},
        expected=3,
    )["status"]
    == "failed"
)
assert (
    execute(
        "discover",
        "--dsn-env",
        "SOURCE_DSN",
        env={**environment, "SOURCE_DSN": make_conninfo(dsn, port=1)},
        expected=3,
    )["status"]
    == "failed"
)
execute(
    "setup",
    "--yes",
    "--dsn-env",
    "SOURCE_DSN",
    "--workspace",
    str(workspace),
    "--table",
    "synthetic",
    "orders",
    expected=3,
)


injected = root / "injected"
execute(
    "setup",
    "--yes",
    "--dsn-env",
    "SOURCE_DSN",
    "--environment-only",
    "--workspace",
    str(injected),
    "--table",
    "synthetic",
    "orders",
)
assert not (injected / ".duckbridge-secrets.json").exists()
assert "dsn_env: SOURCE_DSN" in (injected / "duckbridge.yaml").read_text()
assert execute("--config", str(injected / "duckbridge.yaml"), "run")["status"] == "succeeded"


admin = make_conninfo(dsn, user="postgres", password=os.environ["DUCKBRIDGE_ADMIN_PASSWORD"])
with psycopg.connect(admin, autocommit=True) as pg:
    pg.execute("CREATE TABLE synthetic.unsupported_demo (id bigint PRIMARY KEY, marker uuid)")
    pg.execute("GRANT SELECT ON synthetic.unsupported_demo TO duckbridge_reader")
unsupported = execute(
    "discover",
    "--dsn-env",
    "SOURCE_DSN",
    "--table",
    "synthetic",
    "unsupported_demo",
    "--dry-run",
    expected=3,
)
assert "Unsupported column types" in unsupported["diagnostic"]
advanced = root / "advanced"
execute(
    "setup",
    "--yes",
    "--advanced",
    "--metadata-init",
    "--dsn-env",
    "SOURCE_DSN",
    "--workspace",
    str(advanced),
    "--table",
    "synthetic",
    "orders",
    env={**environment, "DUCKBRIDGE_METADATA_DSN": admin},
)
with psycopg.connect(admin) as pg:
    result = pg.execute("SELECT to_regclass('duckbridge_meta.revision')").fetchone()
    assert result is not None and result[0] is not None


def interactive():
    fields = conninfo_to_dict(dsn)
    interactive_workspace = root / "interactive"
    pid, fd = pty.fork()
    if pid == 0:
        os.execlp(
            "duckbridge",
            "duckbridge",
            "setup",
            "--sslmode",
            "disable",
            "--schema",
            "synthetic",
        )
    table_number = next(
        i for i, row in enumerate(inventory["tables"], 1) if row["table"] == "orders"
    )
    prompts = [
        ("New workspace directory", str(interactive_workspace)),
        ("PostgreSQL host", fields["host"]),
        ("PostgreSQL port", fields["port"]),
        ("Database [", fields["dbname"]),
        ("Read-only PostgreSQL user", fields["user"]),
        ("Password (hidden)", fields["password"]),
        ("Table numbers", str(table_number)),
        ("Create this workspace", "y"),
    ]
    received = b""
    position = 0
    end = time.monotonic() + 20
    while time.monotonic() < end:
        if not select.select([fd], [], [], 0.3)[0]:
            continue
        try:
            data = os.read(fd, 4096)
        except OSError:
            break
        if not data:
            break
        received += data
        if position < len(prompts) and prompts[position][0].encode() in received:
            os.write(fd, (prompts[position][1] + "\n").encode())
            position += 1
    os.close(fd)
    _, status = os.waitpid(pid, 0)
    assert os.waitstatus_to_exitcode(status) == 0
    assert fields["password"].encode() not in received
    assert interactive_workspace.joinpath("duckbridge.yaml").is_file()
    return len(prompts)


inputs = interactive()
print(
    json.dumps(
        {
            "first_raw_after_install_seconds": first_raw_seconds,
            "automated_checks": calls,
            "interactive_inputs": inputs,
            "documented_commands_through_first_extraction": 7,
            "run_id_is_uuid": bool(re.fullmatch(r"[a-f0-9]{32}", published["run_id"])),
        }
    )
)
