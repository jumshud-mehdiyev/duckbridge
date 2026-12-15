"""Workspace-scoped scratch ownership and conservative abandoned-file cleanup."""

from __future__ import annotations

import fcntl
import hashlib
import os
import shutil
import stat
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory, gettempdir

from .storage import workspace_lock


def prefix(workspace: Path) -> str:
    digest = hashlib.sha256(os.fsencode(workspace.resolve())).hexdigest()[:24]
    return f"duckbridge-native-{os.getuid()}-{digest}-"


@contextmanager
def native_scratch(workspace: Path) -> Iterator[tuple[Path, int]]:
    with TemporaryDirectory(prefix=prefix(workspace)) as name:
        directory = Path(name)
        with (directory / ".lease").open("xb") as lease:
            fcntl.flock(lease, fcntl.LOCK_EX)
            # The same open file description is inherited by the native worker.
            yield directory, lease.fileno()


def cleanup_scratch(workspace: Path, *, minimum_age_s: int = 86400) -> int:
    removed = 0
    with workspace_lock(workspace):
        threshold = time.time() - minimum_age_s
        for path in Path(gettempdir()).glob(f"{prefix(workspace)}*"):
            try:
                info = path.lstat()
                if (
                    not stat.S_ISDIR(info.st_mode)
                    or info.st_uid != os.getuid()
                    or info.st_mode & 0o077
                    or info.st_mtime >= threshold
                ):
                    continue
                lease = os.open(path / ".lease", os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
                with os.fdopen(lease, "rb") as marker:
                    if not stat.S_ISREG(os.fstat(marker.fileno()).st_mode):
                        continue
                    fcntl.flock(marker, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    shutil.rmtree(path)
                removed += 1
            except (FileNotFoundError, BlockingIOError, PermissionError):
                continue
    return removed
