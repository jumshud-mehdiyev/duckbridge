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
from uuid import uuid4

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
    assert dsn not in result.stdout + result.stderr
    assert "bad-password-canary" not in result.stdout + result.stderr
    assert conninfo_to_dict(dsn)["password"] not in result.stdout + result.stderr
    assert result.returncode == expected, (args, result.returncode, result.stdout, result.stderr)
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


approved_id = uuid4()
incremental = root / "incremental"
with psycopg.connect(admin) as pg:
    pg.execute("CREATE SCHEMA IF NOT EXISTS duckbridge_source")
    pg.execute(
        "CREATE TABLE IF NOT EXISTS duckbridge_source.identity (singleton bool PRIMARY KEY, source_id uuid NOT NULL)"
    )
    pg.execute(
        "INSERT INTO duckbridge_source.identity VALUES (true, %s) ON CONFLICT (singleton) DO UPDATE SET source_id=excluded.source_id",
        [approved_id],
    )
    pg.execute(
        "CREATE TABLE synthetic.changes (id bigint PRIMARY KEY, changed_at timestamptz NOT NULL)"
    )
    pg.execute("INSERT INTO synthetic.changes VALUES (1, now() - interval '1 day')")
    pg.execute("GRANT USAGE ON SCHEMA duckbridge_source TO duckbridge_reader")
    pg.execute("GRANT SELECT ON duckbridge_source.identity, synthetic.changes TO duckbridge_reader")
arguments = (
    "setup",
    "--yes",
    "--advanced",
    "--workspace",
    str(incremental),
    "--dsn-env",
    "SOURCE_DSN",
    "--environment-only",
    "--table",
    "synthetic",
    "changes",
    "--watermark",
    "changed_at",
    "--start-at",
    "2000-01-01T00:00:00+00:00",
)
assert (
    "does not match"
    in execute(*arguments, "--source-identity", str(uuid4()), expected=3)["diagnostic"]
)
assert not incremental.exists()
execute(
    *arguments,
    "--source-identity",
    str(approved_id),
    "--metadata-activate",
    "changes",
    env={**environment, "DUCKBRIDGE_METADATA_DSN": admin},
)
with psycopg.connect(admin) as pg:
    pg.execute("UPDATE duckbridge_source.identity SET source_id=%s", [uuid4()])
execute("--config", str(incremental / "duckbridge.yaml"), "run", expected=3)
with psycopg.connect(admin) as pg:
    pg.execute("UPDATE duckbridge_source.identity SET source_id=%s", [approved_id])
assert execute("--config", str(incremental / "duckbridge.yaml"), "run")["status"] == "succeeded"


def interactive():
    fields = conninfo_to_dict(dsn)
    interactive_workspace = root / "interactive"
    all_tables = execute("discover", "--dsn-env", "SOURCE_DSN", "--dry-run")["tables"]
    table_number = next(
        i
        for i, row in enumerate(all_tables, 1)
        if (row["schema"], row["table"]) == ("synthetic", "orders")
    )
    interactive_started = time.monotonic()
    pid, fd = pty.fork()
    if pid == 0:
        os.execlp(
            "bash",
            "bash",
            str(root / "online/duckbridge-0.3.0-linux-amd64/install.sh"),
            "--prefix",
            str(root / "interactive-install"),
            "--python",
            sys.executable,
            "--online",
            "--setup-sslmode",
            "disable",
        )
    prompts = [
        ("Install or switch DuckBridge", "y"),
        ("Launch setup now", "y"),
        ("New workspace directory", str(interactive_workspace)),
        ("PostgreSQL host", fields["host"]),
        ("PostgreSQL port", fields["port"]),
        ("Database [", fields["dbname"]),
        ("Read-only PostgreSQL user", fields["user"]),
        ("Password (hidden)", fields["password"]),
        ("Table numbers", str(table_number)),
        ("Create this workspace", "y"),
        ("Run the first extraction now", "y"),
        ("Daily systemd user schedule", "01:37"),
        ("Enable this timer", "y"),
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
    assert os.waitstatus_to_exitcode(status) == 0, (
        position,
        received.replace(fields["password"].encode(), b"[redacted]").decode(errors="replace")[
            -2000:
        ],
    )
    assert fields["password"].encode() not in received
    assert position == len(prompts)
    assert interactive_workspace.joinpath("duckbridge.yaml").is_file()
    assert execute("--config", str(interactive_workspace / "duckbridge.yaml"), "status")[
        "last_success"
    ]
    units = Path(os.environ["XDG_CONFIG_HOME"]) / "systemd/user"
    (timer,) = units.glob("duckbridge-*.timer")
    assert "01:37:00" in timer.read_text()
    subprocess.run(
        ["systemctl", "--user", "is-active", timer.name], check=True, stdout=subprocess.DEVNULL
    )
    subprocess.run(["systemctl", "--user", "disable", "--now", timer.name], check=True)

    return len(prompts), round(time.monotonic() - interactive_started, 3)


inputs, interactive_seconds = interactive()
print(
    json.dumps(
        {
            "first_raw_after_install_seconds": first_raw_seconds,
            "automated_checks": calls,
            "interactive_inputs": inputs,
            "interactive_install_to_timer_seconds": interactive_seconds,
            "documented_commands_through_install_extraction_and_schedule": 4,
            "run_id_is_uuid": bool(re.fullmatch(r"[a-f0-9]{32}", published["run_id"])),
        }
    )
)
