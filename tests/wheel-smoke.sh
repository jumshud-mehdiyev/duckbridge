#!/usr/bin/env bash
set -euo pipefail

wheel=$(realpath "${1:?pass the built wheel path}")
repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
cp "$repo/examples/synthetic/config.yaml" "$scratch/"
cp -r "$repo/examples/synthetic/sql" "$scratch/"
cd "$scratch"
python3.12 -m venv runtime
runtime/bin/python -m pip install "$wheel"
runtime/bin/python -m pip check
runtime/bin/python - <<'PY'
from importlib.metadata import distribution, version
from pathlib import Path

import duckbridge
import duckdb
import psycopg
from psycopg import pq

assert Path(duckbridge.__file__).resolve().is_relative_to(Path("runtime").resolve())
dist = distribution("duckbridge-etl")
assert dist.version == "0.1.1"
assert dist.metadata["License-Expression"] == "Apache-2.0"
assert dist.metadata.get_all("License-File") == ["LICENSE"]
assert any(str(path).endswith(".dist-info/licenses/LICENSE") for path in dist.files or ())
assert {entry.name for entry in dist.entry_points if entry.group == "console_scripts"} == {
    "duckbridge", "duckbridge-worker",
}
assert duckdb.__version__ == version("duckdb") == "2.0.1"
assert psycopg.__version__ == version("psycopg") == version("psycopg-binary") == "3.3.10"
assert pq.__impl__ == "binary"
assert version("PyYAML") == "6.0.2"
assert version("pydantic") == "2.11.9"
PY
runtime/bin/duckbridge metadata serving refresh --help >/dev/null
runtime/bin/duckbridge metadata serving validate --help >/dev/null
cli=(runtime/bin/duckbridge --config config.yaml)
"${cli[@]}" config validate
"${cli[@]}" plan
"${cli[@]}" init
"${cli[@]}" run
"${cli[@]}" history --limit 1 > history.json
runtime/bin/python - <<'PY'
import json
from pathlib import Path

import duckdb

runs = json.loads(Path("history.json").read_text())["runs"]
assert len(runs) == 1 and runs[0]["status"] == "succeeded"
with duckdb.connect("state/analytics.duckdb", read_only=True) as db:
    assert db.execute("SELECT count(*) FROM gold.customer_sales").fetchone() == (12,)
print("Installed-wheel smoke passed")
PY

if [[ -n ${DUCKBRIDGE_TEST_POSTGRES_EXTENSION:-} ]]; then
    runtime/bin/python - <<'PY'
import hashlib
import os
from pathlib import Path

import yaml

path = Path("config.yaml")
config = yaml.safe_load(path.read_text())
extension = Path(os.environ["DUCKBRIDGE_TEST_POSTGRES_EXTENSION"]).resolve()
with extension.open("rb") as stream:
    digest = hashlib.file_digest(stream, "sha256").hexdigest()
config["postgres_extension"] = {
    "path": str(extension), "sha256": digest, "allow_unsigned_local_build": True,
}
config["datasets"][0]["extract"]["engine"] = "attach"
config["datasets"][1]["extract"].update(
    engine="postgres_query", remote_sql="sql/products_remote.sql",
)
Path("sql/products_remote.sql").write_text("SELECT id, name, price FROM synthetic.products")
path.write_text(yaml.safe_dump(config))
PY
    "${cli[@]}" config validate
    "${cli[@]}" run
    runtime/bin/python - <<'PY'
import duckdb

with duckdb.connect("state/analytics.duckdb", read_only=True) as db:
    assert db.execute("SELECT count(*) FROM raw.customers").fetchone() == (12,)
    assert db.execute("SELECT count(*) FROM raw.products").fetchone() == (8,)
    assert db.execute("SELECT count(*) FROM gold.customer_sales").fetchone() == (12,)
print("Installed-wheel native extraction smoke passed")
PY
fi

# Exercise the SQL migration packaged in the installed wheel on a disposable database.
if [[ -n ${DUCKBRIDGE_ADMIN_PASSWORD:-} ]]; then
    runtime/bin/python - <<'PY'
import json
import os
import subprocess
from pathlib import Path
from uuid import uuid4

import psycopg
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo

source = os.environ["DUCKBRIDGE_SYNTHETIC_DSN"]
params = conninfo_to_dict(source)
assert params.get("host") == "127.0.0.1" and params.get("dbname") == "duckbridge_synthetic"
assert params.get("user") == "duckbridge_reader" and not params.keys() & {"hostaddr", "service"}
admin = make_conninfo(source, user="postgres", password=os.environ["DUCKBRIDGE_ADMIN_PASSWORD"])
database = "duckbridge_wheel_" + uuid4().hex
env = {**os.environ, "DUCKBRIDGE_METADATA_DSN": make_conninfo(admin, dbname=database)}

def command(*args):
    result = subprocess.run(
        ["runtime/bin/duckbridge", "metadata", *args], env=env,
        capture_output=True, text=True, check=True, timeout=30,
    )
    return json.loads(result.stdout)

with psycopg.connect(admin, autocommit=True) as provisioner:
    provisioner.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(database)))
    try:
        assert command("init")["migrations"] == [1, 2, 3, 4]
        revision = command("import", str(Path("config.yaml").resolve()))["revision_id"]
        assert command("validate", "--revision", revision)["status"] == "valid"
        assert command("plan", "--revision", revision)["order"][-1] == "gold_customer_sales"
        assert command("activate", "--revision", revision)["status"] == "active"
        assert command("run", "--request-key", "wheel-smoke")["state"] == "SUCCESS"
        assert command("history")["runs"][0]["receipt"]["run_id"]
        assert command("submit", "--request-key", "worker-smoke")["status"] == "submitted"
        for state in ("SUCCESS", "IDLE"):
            worker = subprocess.run(
                ["runtime/bin/duckbridge-worker", "--pipeline", "default"],
                env=env, capture_output=True, text=True, check=True, timeout=30,
            )
            assert json.loads(worker.stdout)["state"] == state
    finally:
        provisioner.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(database)))
print("Installed-wheel metadata migration and execution smoke passed")
PY
fi
