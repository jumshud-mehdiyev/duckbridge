import argparse
import json
import os
from pathlib import Path
from types import SimpleNamespace

import pytest

from duckbridge.discovery import mapped_type
from duckbridge.onboarding import (
    SECRET_ENV,
    SECRET_FILE,
    config_for,
    guarded_resources,
    scoped_secret,
)
from duckbridge.storage import RunError


def test_limited_resources_refuse_setup_before_writes():
    args = argparse.Namespace(memory_mb=None, threads=None, spill_mb=None, batch_size=None)
    host = {
        "recommended": {"memory_mb": 32, "threads": 1, "spill_mb": 128},
        "memory_available_mib": 60,
        "effective_cpus": 1,
        "disk_free_mib": 1024,
    }
    with pytest.raises(RunError, match="available memory"):
        guarded_resources(host, args, [])
    host["memory_available_mib"] = 128
    host["disk_free_mib"] = 200
    with pytest.raises(RunError, match="Insufficient disk"):
        guarded_resources(host, args, [])


def test_scoped_secret_requires_private_regular_file(tmp_path: Path, monkeypatch):
    monkeypatch.delenv(SECRET_ENV, raising=False)
    plan = SimpleNamespace(sources={"test": SimpleNamespace(dsn_env=SECRET_ENV)})
    file = tmp_path / SECRET_FILE
    file.write_text(json.dumps({SECRET_ENV: "synthetic-credential"}))
    file.chmod(0o644)
    with pytest.raises(RunError, match="private file"):
        with scoped_secret(tmp_path / "duckbridge.yaml", plan):
            pytest.fail("Public file was accepted")
    file.chmod(0o600)
    with scoped_secret(tmp_path / "duckbridge.yaml", plan):
        assert os.environ[SECRET_ENV] == "synthetic-credential"
    assert SECRET_ENV not in os.environ
    file.unlink()
    file.symlink_to(tmp_path / "other")
    with pytest.raises(RunError, match="safely open"):
        with scoped_secret(tmp_path / "duckbridge.yaml", plan):
            pytest.fail("Symlink was accepted")


def test_unsupported_types_require_explicit_selection():
    assert mapped_type(1700, "numeric(20,4)") == "DECIMAL(20,4)"
    assert mapped_type(1700, "numeric(40,2)") is None
    assert mapped_type(2950, "uuid") is None
    tables = [
        {
            "schema": "Example",
            "table": "Records",
            "columns": [
                {"name": "id", "type": "INTEGER", "nullable": False},
                {"name": "uuid", "type": None, "nullable": False},
            ],
        }
    ]
    resources = {"memory_mb": 64, "threads": 1, "spill_mb": 64, "batch_size": 2048}
    with pytest.raises(RunError, match="Unsupported"):
        config_for(tables, resources, SECRET_ENV, supported_only=False)
    config = config_for(tables, resources, SECRET_ENV, supported_only=True)
    assert config["datasets"][0]["extract"]["load_type"] == "FULL_REFRESH"
    assert config["datasets"][0]["extract"]["count_mode"] == "NONE"
    assert len(config["datasets"][0]["columns"]) == 1
