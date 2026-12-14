import errno

import duckdb
import pytest

from duckbridge.config import Rule
from duckbridge.runner import diagnostic, violations
from duckbridge.storage import RunError


def test_resource_failures_report_only_fixed_diagnostics() -> None:
    assert (
        diagnostic(OSError(errno.ENOSPC, "private path"), "publication")
        == "workspace_disk_exhausted"
    )
    assert (
        diagnostic(duckdb.OutOfMemoryException("private value"), "quality")
        == "workspace_memory_exhausted"
    )
    spill = duckdb.OutOfMemoryException("failed to offload: max_temp_directory_size")
    assert diagnostic(spill, "quality") == "workspace_spill_exhausted"


def test_sql_quality_rejects_multiple_rows() -> None:
    with duckdb.connect() as db:
        db.execute("CREATE TABLE candidate_rows AS SELECT 1 AS i")
        rule = Rule(id="sql_rule", kind="sql", sql="rule.sql")
        with pytest.raises(RunError, match="invalid_quality_result"):
            violations(db, "candidate_rows", rule, 1, "SELECT i FROM candidate UNION ALL SELECT 0")


def test_native_extension_rejects_fifo_without_reading_it(tmp_path) -> None:
    import os

    from duckbridge.config import PostgresExtension
    from duckbridge.native_extract import prepare_extension

    artifact = tmp_path / "artifact"
    os.mkfifo(artifact)
    spec = PostgresExtension(path=str(artifact), sha256="0" * 64)
    with pytest.raises(RunError, match="postgres_extension_invalid_file"):
        prepare_extension(spec, tmp_path)
    assert not (tmp_path / "postgres_scanner.duckdb_extension").exists()
