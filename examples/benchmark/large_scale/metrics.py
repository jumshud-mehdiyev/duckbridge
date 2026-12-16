"""Linux and PostgreSQL counters for one isolated benchmark run."""

import os
import shutil
from pathlib import Path

CGROUP_ROOT = Path("/sys/fs/cgroup")
GIB = 1024**3
MIB = 1024**2
RESERVE = 2 * GIB
# Planning envelopes, not measured bytes per row. Include index build and updates.
BYTES_PER_ROW = {
    "postgres_heap_indexes": 550,
    "postgres_wal": 350,
    "postgres_temp": 200,
    "duckdb_published": 300,
    "duckdb_staging_and_native_scratch": 600,
    "duckdb_wal": 200,
}


# Full-refresh measurements at 10M showed about 360 B/row for source
# relations, 205 for the target, and 103 for native scratch. Leave headroom
# for wider pages and transient growth. Spill is reserved separately.
FULL_REFRESH_BYTES_PER_ROW = {
    **BYTES_PER_ROW,
    "postgres_heap_indexes": 500,
    "postgres_wal": 150,
    "duckdb_staging_and_native_scratch": 250,
}


def read(path):
    try:
        return path.read_text().strip()
    except OSError:
        return None


def active_cgroup():
    for line in (read(Path("/proc/self/cgroup")) or "").splitlines():
        hierarchy, controllers, group = line.split(":", 2)
        if hierarchy == "0" and not controllers:
            path = CGROUP_ROOT / group.lstrip("/")
            if path.is_dir():
                return path
    return CGROUP_ROOT


CGROUP = active_cgroup()


def inherited_limits(filename):
    return [
        value
        for directory in (CGROUP, *CGROUP.parents)
        if directory.is_relative_to(CGROUP_ROOT)
        if (value := read(directory / filename)) is not None
    ]


def counter(path):
    value = read(path)
    return int(value) if value and value.isdecimal() else None


def assess(path, rows, spill, memory, timeout, *, measured_envelope=False, lean_heap=False):
    disk = shutil.disk_usage(path)
    physical = os.sysconf("SC_PHYS_PAGES") * os.sysconf("SC_PAGE_SIZE")
    limits = [int(value) for value in inherited_limits("memory.max") if value.isdecimal()]
    limit = min(limits, default=None)
    current = counter(CGROUP / "memory.current")
    meminfo = dict(line.split(":", 1) for line in Path("/proc/meminfo").read_text().splitlines())
    available = int(meminfo["MemAvailable"].split()[0]) * 1024
    memory_available = (
        min(available, limit - current) if limit is not None and current is not None else available
    )
    quotas = [quota for quota in inherited_limits("cpu.max") if not quota.startswith("max ")]
    cpu_max = min(
        quotas, key=lambda quota: int(quota.split()[0]) / int(quota.split()[1]), default=None
    )
    rate = FULL_REFRESH_BYTES_PER_ROW if measured_envelope else BYTES_PER_ROW
    if measured_envelope and lean_heap:
        # The lean physical heap and primary index used 297 B/fact at
        # 10M, 20M, 30M and 50M. Round up by more than one third.
        rate = {**rate, "postgres_heap_indexes": 400}
    fixed = (spill + 512) * MIB + (3 * GIB if measured_envelope else 0)
    per_row = sum(rate.values())
    return {
        "logical_cpus": os.cpu_count(),
        "affinity_cpus": len(os.sched_getaffinity(0)),
        "cgroup_cpu_max": cpu_max,
        "cgroup_scope": "root" if CGROUP == CGROUP_ROOT else "current v2 group",
        "physical_memory_bytes": physical,
        "cgroup_memory_limit_bytes": limit,
        "cgroup_memory_current_bytes": current,
        "disk_total_bytes": disk.total,
        "disk_free_bytes": disk.free,
        "disk_reserve_bytes": RESERVE,
        "configured_duckdb_memory_mib": memory,
        "configured_spill_mib": spill,
        "per_trial_timeout_seconds": timeout,
        "storage_envelope": (
            "physical-full-refresh-lean"
            if measured_envelope and lean_heap
            else "physical-full-refresh-10m"
            if measured_envelope
            else "legacy"
        ),
        "storage_estimate_bytes": {key: value * rows for key, value in rate.items()},
        "fixed_spill_and_fixture_allowance_bytes": fixed,
        "disk_planning_max_rows": max(0, (disk.free - RESERVE - fixed) // per_row),
        "memory_budget_ok": memory_available >= (memory + 2048) * MIB,
    }


def postgres_sample(pg):
    row = pg.execute("""
        SELECT blks_read, blks_hit, temp_bytes FROM pg_stat_database WHERE datname=current_database()
    """).fetchone()
    sessions = pg.execute("""
        SELECT count(*) FILTER (WHERE backend_type='client backend'),
               count(*) FILTER (WHERE backend_type='parallel worker')
        FROM pg_stat_activity WHERE usename='duckbridge_reader' AND datname=current_database()
    """).fetchone()
    return dict(zip(("blocks_read", "blocks_hit", "temp_bytes"), row, strict=True)), sessions


def process_io(pid):
    content = read(Path(f"/proc/{pid}/io"))
    if content is None:
        return {}
    return {
        name.rstrip(":"): int(value)
        for name, value in map(str.split, content.splitlines())
        if name in {"read_bytes:", "write_bytes:"}
    }


def system_sample():
    cpu = read(CGROUP / "cpu.stat") or ""
    io = read(CGROUP / "io.stat") or ""
    result = {k: int(v) for k, v in map(str.split, cpu.splitlines()) if k == "usage_usec"}
    for line in io.splitlines():
        for item in line.split()[1:]:
            key, value = item.split("=")
            if key in {"rbytes", "wbytes"}:
                result[key] = result.get(key, 0) + int(value)
    return result


def file_peaks(root):
    sizes = dict(database=0, wal=0, scratch=0, spill=0)
    for directory, _, filenames in os.walk(root):
        for name in filenames:
            path = Path(directory) / name
            if path == root / "out.duckdb":
                key = "database"
            elif path.suffix == ".wal":
                key = "wal"
            elif any(part.endswith(".tmp") for part in path.parts):
                key = "spill"
            elif path.suffix in {".duckdb", ".duckdb_extension"}:
                key = "scratch"
            else:
                continue
            try:
                sizes[key] += path.stat().st_size
            except FileNotFoundError:
                pass
    return sizes


def delta(before, after):
    return {key: after[key] - value for key, value in before.items() if key in after}
