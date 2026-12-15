import os
from datetime import UTC, date, datetime
from pathlib import Path

import pytest

from duckbridge.metadata import Schedule
from duckbridge.scratch import cleanup_scratch, native_scratch, prefix
from duckbridge.worker import window_day


@pytest.mark.parametrize("instant", ["2025-11-02T05:30:00", "2025-11-02T06:30:00"])
def test_fall_back_window_uses_one_local_slot(instant: str) -> None:
    policy = Schedule(timezone="America/New_York", window_start="01:00", window_end="02:00")
    assert window_day(policy, datetime.fromisoformat(instant).replace(tzinfo=UTC)) == date(
        2025, 11, 2
    )


def test_cleanup_only_removes_expired_and_unleased_scratch(tmp_path: Path) -> None:
    workspace = tmp_path / "workspace.duckdb"
    with native_scratch(workspace) as (active, _):
        abandoned = active.parent / f"{prefix(workspace)}abandoned_test"
        abandoned.mkdir(mode=0o700)
        try:
            (abandoned / ".lease").touch()
            os.utime(active, (1, 1))
            os.utime(abandoned, (1, 1))
            assert cleanup_scratch(workspace) == 1
            assert active.is_dir()
            assert not abandoned.exists()
        finally:
            if abandoned.exists():
                (abandoned / ".lease").unlink()
                abandoned.rmdir()
