"""Measure local resources for conservative onboarding defaults."""

from __future__ import annotations

import os
import platform
import shutil
from pathlib import Path
from typing import Any

MIB = 2**20


def read(path: Path) -> str:
    try:
        return path.read_text().strip()
    except OSError:
        return ""


def cgroup_dirs(root: Path, controller: str) -> list[Path]:
    for line in read(Path("/proc/self/cgroup")).splitlines():
        _, controllers, relative = line.split(":", 2)
        if controllers == controller or controller in controllers.split(","):
            base = root / controller if controller else root
            path = base.joinpath(relative.lstrip("/")).resolve()
            if path.is_relative_to(base):
                return [p for p in (path, *path.parents) if p.is_relative_to(base)]
    return []


def numeric(path: Path) -> int | None:
    value = read(path)
    return int(value) if value.isdecimal() else None


def inspect_host(destination: Path) -> dict[str, Any]:
    ancestor = destination.absolute()
    while not ancestor.exists():
        ancestor = ancestor.parent
    ancestor = ancestor.resolve()
    meminfo = read(Path("/proc/meminfo")).splitlines()
    available = next(
        (int(line.split()[1]) * 1024 for line in meminfo if line.startswith("MemAvailable:")), 0
    )
    cpus = len(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else os.cpu_count() or 1
    root = Path("/sys/fs/cgroup")
    for group in cgroup_dirs(root, "") + cgroup_dirs(root, "memory"):
        limit = numeric(group / "memory.max")
        used = numeric(group / "memory.current")
        if limit is None:
            limit = numeric(group / "memory.limit_in_bytes")
            used = numeric(group / "memory.usage_in_bytes")
        if limit is not None and used is not None:
            available = min(available, max(0, limit - used))
    for group in cgroup_dirs(root, "") + cgroup_dirs(root, "cpu"):
        settings = read(group / "cpu.max").split()
        if len(settings) == 2 and settings[0].isdigit() and int(settings[1]) > 0:
            cpus = min(cpus, max(1, int(settings[0]) // int(settings[1])))
        quota = numeric(group / "cpu.cfs_quota_us")
        period = numeric(group / "cpu.cfs_period_us")
        if quota and period:
            cpus = min(cpus, max(1, quota // period))
    filesystem, depth = "unknown", -1
    for line in read(Path("/proc/self/mountinfo")).splitlines():
        mount, _, properties = line.partition(" - ")
        mountpoint = Path(mount.split()[4].replace(r"\040", " "))
        if ancestor.is_relative_to(mountpoint) and len(mountpoint.parts) > depth:
            filesystem, depth = properties.split()[0], len(mountpoint.parts)
    free = shutil.disk_usage(ancestor).free // MIB
    try:
        distro = platform.freedesktop_os_release()
    except OSError:
        distro = {}
    return {
        "distribution": distro.get("ID"),
        "distribution_version": distro.get("VERSION_ID"),
        "system": platform.system(),
        "architecture": platform.machine(),
        "python": platform.python_version(),
        "filesystem": filesystem,
        "effective_cpus": cpus,
        "memory_available_mib": available // MIB,
        "disk_free_mib": free,
        "recommended": {
            "memory_mb": min(2048, max(32, available // (4 * MIB))),
            "threads": min(4, cpus),
            "spill_mb": min(8192, free // 8),
            "batch_size": 2048 if available < 2 * 1024 * MIB else 8192,
            "connection_limit": 1,
        },
    }
