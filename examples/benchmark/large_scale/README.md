# Physical PostgreSQL event benchmark

This harness qualifies the existing DuckBridge runner on a materialized event heap with four dimension heaps. It separates source construction, ETL, on-demand SQL, and queries over published Gold. It uses the same data and SQL expressions across extraction engines. Each published Gold result is checked against PostgreSQL, including exact distinct counts, decimals and NULLs.

## Run the 1M profile

Use Python 3.12, Linux, Docker Compose v2 and a disposable host or runner. Install the project with `python -m pip install -e '.[test]'`. Generate and retain the JSONL on a disk visible to the runner, with enough free space for the PostgreSQL Docker data root as well. Run from the repository root.

```bash
(
  set -euo pipefail
  set +u  # The synthetic fixture generates secrets when variables are unset.
  export COMPOSE_PROJECT_NAME="duckbridge-physical-${BASHPID}"
  trap 'docker compose down -v' EXIT
  source examples/synthetic/local-env.sh
  work=$(mktemp -d)
  bash scripts/build-postgres-extension.sh "$work/scanner"
  python examples/benchmark/large_scale/benchmark.py \
    --millions 1 --repetitions 3 --threads 2 --memory 1024 --spill 1024 \
    --scratch "$work" --postgres-container "$(docker compose ps -q postgres)" \
    --extension "$work/scanner/build/extension/postgres_scanner/postgres_scanner.duckdb_extension" \
    | tee physical-1m.jsonl
  python examples/benchmark/large_scale/summarize.py physical-1m.jsonl
)
```

Use `--assess-only` to check capacity without opening PostgreSQL. Supported fact sizes in millions are 1, 10, 50, 100, 300, 500 and 1000. The default profile compares three engines with EXACT source counts, runs the on-demand SQL suite, and measures separate incremental and static/mutable runs. `--engines psycopg` skips scanner compilation and isolates the compatibility path. `--full-only` runs extraction and analytics without the change scenarios. The GitHub workflow runs three 1M repetitions and a separate capacity-checked 10M full-refresh pilot. The 1M profile was qualified before the first 10M attempt. The workflow retains JSONL and summary artifacts even when a measurement fails. Each job has a 45-minute deadline. The single 10M pilot provides scale evidence with no estimate of repeatability.

Source PostgreSQL 15.20 uses a read-only extraction login. Source generation uses an isolated fixture owner on loopback and refuses to reuse an existing benchmark schema. Source event and business identifiers are PostgreSQL UUIDs. Canonical stored text projections on the same heap let all three existing extractors use supported VARCHAR mappings. There are no generated source views. The fact distribution includes a concentrated recipient population, skewed statuses and channels, multiple years, a recent mutable slice, NULLs, variable-length payloads and exact decimal amounts. The recent date anchor is recorded. The generator commits one bounded batch at a time and records heap, index, WAL and planner statistics. PostgreSQL source state is reset with a vacuum between change scenarios. The 0.1%, 1% and 5% changes combine deterministic updates and inserts.

## Measurements and interpretation

- An ETL repetition starts in a fresh DuckDB workspace. Change trials bootstrap independently and measure the following refresh separately. Source generation, reset, and correctness queries are excluded from ETL time. Change runs still rebuild their downstream transformations and Gold.
- Bound engine threads, memory and spill separately. PostgreSQL analytical SQL uses one backend, no parallel workers and 32 MiB per work-memory operation. The configured DuckDB memory limit is a buffer-manager target. Process RSS and sampled cgroup memory are reported separately. PostgreSQL and DuckDB budgets apply to different units of work.
- Configurations use the ordinary YAML validator, runner, writer lock, quality validation and commit path. Bench-only timers wrap existing extraction, merge, transformation and rule calls. The additional publication timer starts after the final prepared dataset and includes table swaps, audit writes and commit or rollback. Stage timestamps overlap where appropriate and are not an additive decomposition.
- Polling samples file sizes, source connections and cgroup memory every 200 ms, so brief peaks can go unseen. Parent and native child peak RSS are separate process counters. Cgroup CPU and I/O can include unrelated processes in the runner cgroup. PostgreSQL database block and temp counters are cumulative, can lag, and cover all activity in the isolated source database. `--postgres-container` adds container-wide source CPU. Physical device I/O may be unavailable or omit buffered writes. The source-side WAL figure is directory occupancy, not generated WAL volume.
- ETL trials use fresh targets and uncontrolled source/OS caches. Engine order reverses on alternate repetitions. On-demand PostgreSQL and DuckDB execute COUNT, filtering, grouped sums, exact distinct and the joined daily aggregation. Precomputed Gold latency is emitted separately. Exact comparison uses ordered rows with native Python decimal and NULL equality. The SHA-256 in JSONL is a result fingerprint for later comparison.
- An injected pre-commit failure checks that the prior Gold, publication receipt, checkpoint and Raw count persist. The immediate retry must publish the expected result. Expected failures and unexpected trial failures remain observable in JSONL. Interrupted runners can leave a synthetic schema or workspace. Stop the disposable fixture before cleanup. Never remove a workspace in use.
- Optional FDW measurements use the repository's verified PostgreSQL 15/duckdb_fdw 2.0.2/libduckdb 2.0.1 fixture. Build it with `scripts/build-serving-fdw.sh`, source `scripts/start-serving-fixture.sh`, then call `start_serving_fixture "$artifacts" "$work" "$container_name"` before the benchmark. Pass `--scratch "$work" --fdw-mount /workspace_ro`. The mount must be read-only and on the same host. The harness rolls back the test server/table registration and verifies foreign catalog storage and exact Gold parity. Remove the disposable FDW container after the run.

## Capacity and scale progression

The check assumes one shared storage budget. If PostgreSQL, DuckDB, native scratch or WAL live on separate volumes, inspect each volume separately and use the total as an additional check. The check preserves 2 GiB of free space plus configured spill and a fixture allowance. The per-row estimate includes 550 bytes for PostgreSQL heap/indexes, 550 for PostgreSQL WAL and temporary files, and 1,100 for published and staged DuckDB data, DuckDB WAL, and native extraction scratch. These are planning allowances. Actual sizes vary with payload entropy, update bloat, checkpoint frequency, and engine. Increase headroom if multiple benchmark jobs share a host.

Start at 1M. Run the 10M and 50M profiles in order after confirming capacity from the preceding physical trial. Larger sizes need their own capacity decision and should use a dedicated host. Do not derive a throughput or memory ceiling by multiplying the 1M runtime. Joins, DISTINCT, and spill can change the scaling curve.

| Profile | Planning envelope before fixed allowances | Starting host for a dedicated characterization run |
| --- | ---: | --- |
| 100M | 220 GB | 8 vCPU, 32 GiB RAM, 300 GB free local SSD/NVMe |
| 300M | 660 GB | 16 vCPU, 64 GiB RAM, 850 GB free local SSD/NVMe |
| 500M | 1.10 TB | 24 vCPU, 96 GiB RAM, 1.4 TB free local SSD/NVMe |

These hosts are sizing proposals for staged testing. Set operation and job deadlines, give PostgreSQL and DuckDB separate budget envelopes, and record the observed RSS, cgroup peak, source relations, WAL, and spill at each smaller size before moving up.
