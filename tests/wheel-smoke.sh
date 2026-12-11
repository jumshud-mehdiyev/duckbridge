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
from importlib.metadata import version
from pathlib import Path

import duckbridge
import duckdb
import psycopg
from psycopg import pq

assert Path(duckbridge.__file__).resolve().is_relative_to(Path("runtime").resolve())
assert duckdb.__version__ == version("duckdb") == "2.0.1"
assert psycopg.__version__ == version("psycopg") == version("psycopg-binary") == "3.3.10"
assert pq.__impl__ == "binary"
assert version("PyYAML") == "6.0.2"
assert version("pydantic") == "2.11.9"
PY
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
