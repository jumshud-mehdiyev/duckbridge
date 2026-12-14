# DuckBridge

DuckBridge is a Python 3.12 batch CLI that refreshes native DuckDB analytical tables from PostgreSQL. Versioned YAML declares connections, projections, dependencies, column contracts, and quality rules. The Phase 1 runtime runs locally during an off-hours window and stores Raw, Silver, Gold, and operational history in one DuckDB file.

## Install

Use Python 3.12 on Linux with local storage and POSIX file locking. Build and install the wheel from a checkout:

```sh
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install build==1.3.0
python -m build --wheel
python -m pip install dist/duckbridge-0.1.0-py3-none-any.whl
python -m pip check
```

The wheel pins DuckDB **2.0.1**, psycopg and its bundled binary **3.3.10**, PyYAML **6.0.2**, and Pydantic **2.11.9**. Docker Compose is used only for the synthetic fixture.

## Configuration and CLI

Every command takes `--config PATH` before its subcommand. Commands write JSON to standard output. `history --limit N` defaults to 20 runs.

| Command | Behavior |
| --- | --- |
| `config validate` | Validate YAML fields, identifiers, mappings, dependencies, and SQL inputs locally. |
| `plan` | Show the complete DAG in deterministic topological order. Lexicographic order breaks ties within each ready batch. |
| `init` | Create the local file and initialize the native catalog under the writer lock. |
| `run` | Initialize if needed, refresh every configured dataset, and atomically publish the results. |
| `history` | Read run status, timestamps, duration, digests, engine versions, dataset counts, and rule results. |

| Exit code | Meaning |
| --- | --- |
| 0 | Command succeeded |
| 2 | CLI usage error or invalid configuration |
| 3 | Workspace, extraction, transformation, quality, or publication failure |
| 4 | Another DuckBridge writer owns the workspace, or a native file lock outlasted the writer's retry budget |
| 130 | Run cancelled with Ctrl-C |

[The synthetic configuration](examples/synthetic/config.yaml) is a runnable v1 reference. The workspace path resolves relative to the YAML file unless it is absolute. Set `busy_timeout_ms` for file-open wait, `threads` and `memory_mb` for DuckDB, and `spill_mb` for the temporary directory beside the workspace. Put workspace state in a directory owned by the runner with restricted permissions. Keep its `.lock` file in place across runs. For multiple scheduled invocations, use the same canonical workspace path on one host.

Each `sources` entry names a runtime environment variable holding a psycopg DSN. Use a single isolated PostgreSQL endpoint per DSN and a role with only database connect, schema usage, and select grants. Configure `batch_size`, `connect_timeout_s`, `statement_timeout_s`, `idle_timeout_s`, and `extraction_timeout_s` per source. Datasets run sequentially. Workspace and source connection ceilings default to one. Native extraction accepts a source ceiling up to the workspace ceiling, with a maximum of eight. EXACT requires a source ceiling of one. psycopg always opens one connection. A validated configuration requires no database credentials until extraction.

A Raw dataset declares `extract.connection`, `schema_name`, `table`, and an explicit list of columns. PostgreSQL built-in scalar types supported by Raw are boolean, smallint, integer, bigint, real, double precision, text/char/varchar, date, timestamp with or without time zone, and fixed-precision numeric representable by the declared DuckDB decimal. Expose other types through a source-owned view that casts each projected field to a supported type. Each mapping has a `source` field, `target` name, DuckDB `type`, and optional `nullable` flag (default true). Silver and Gold supply a SQL path and name their upstream dataset IDs in `depends_on`. Their queries refer to those IDs as unqualified relations. The runner binds them to staged candidates and applies the mapped casts and column names. For example, the Silver query emits `line_total`, which the metadata publishes as `net_amount DECIMAL(14,2)`.

SQL files must be relative to the config directory and contain one SELECT statement. Keep configuration and reviewed SQL under change control. DuckDB disables external access and extension install/autoload for validation, transformation, and quality SQL. Dependency and syntax checks run before source access. Source schema checks and SQL binding against actual columns run during execution.

Quality rule IDs are unique within each dataset:

- `not_null` checks rows for NULL in any configured column. Mapping `nullable: false` always blocks on NULL and adds a native NOT NULL constraint to the publication.
- `unique` checks configured columns as a composite key and reports the number of duplicate groups. NULLs group together. Pair with a nullability check for non-nullable keys.
- `row_count` checks inclusive `minimum` and/or `maximum` bounds.
- `sql` reads the staged dataset as `candidate` and returns one nonnegative integer violation count. Zero passes.
- Rules block by default. Set `blocking: false` to retain a failed check as a warning on a successful run.

## PostgreSQL metadata control plane

Use `duckbridge metadata` to initialize a PostgreSQL catalog, import and activate an immutable revision, preview the plan, run a pipeline by idempotency key, and reconcile a lost acknowledgment. Standalone YAML remains available. DuckDB records the publication receipt atomically with its tables, and PostgreSQL mirrors the receipt and step outcomes afterward. See the [metadata setup and recovery guide](docs/METADATA.md).

## Scheduling and orchestration

Submit an idempotent request with `duckbridge metadata submit` and run one polling cycle with `duckbridge-worker`. See the [scheduling guide](docs/SCHEDULING.md) for IANA windows, bounded retries, cron, systemd and optional Airflow submission.

## Advanced strategies

Opt in to bounded INCREMENTAL upsert or append, STATIC_MUTABLE extraction, and DATE_BATCH transformation. Change extraction uses psycopg for the qualified snapshot and checkpoint path. See the [strategy contracts, examples, and recovery guide](docs/STRATEGIES.md).

## Native extraction opt-in

For STANDARD full refresh, `attach` uses a read-only PostgreSQL attachment and native CTAS. It is the preferred native profile. YAML v1 without an engine continues to use `psycopg`. Choose `postgres_query` for a reviewed remote SELECT and provide its relative `remote_sql` file. The runner projects the configured source columns from that query. EXACT wraps the same query to count rows in the same transaction, so use a deterministic SELECT with the required column aliases.

Configure a PostgreSQL extension compatible with DuckDB 2.0.1. Supply the artifact path and a SHA-256 from a trusted release or local build. The worker loads a private copy only after verifying its digest. Signed extensions are required by default. The official artifact endpoint was unavailable in the qualification environment. A pinned source build passed against PostgreSQL 15.20, but signed deployment remains unqualified.

```yaml
postgres_extension:
  path: /path/to/postgres_scanner.duckdb_extension
  sha256: "<64 lowercase hexadecimal digits from a trusted artifact>"
  allow_unsigned_local_build: false
```

On a Raw dataset, keep its existing connection, schema, table and columns, and add:

```yaml
engine: attach
load_type: FULL_REFRESH
strategy: STANDARD
count_mode: EXACT
```

For an isolated Linux x86-64 qualification environment with Git, CMake, Ninja, a C/C++ toolchain, OpenSSL development headers and curl installed, build the local test artifact with `bash scripts/build-postgres-extension.sh /path/to/empty/build-dir`. Use the printed digest and set `allow_unsigned_local_build: true` only for that reviewed artifact. This setting applies only to the extraction subprocess. The build helper uses the pinned wheel's libpq 18.7 and verified public source revisions. Keep the build and its library dependencies available for the worker.

The existing writer lock spans native extraction and publication. The worker stages into a private native scratch file and shuts down before configured SQL runs. The writer imports it using generated SQL, detaches it, and disables external access under locked configuration. Native timeout and cancellation terminate the worker. PostgreSQL statement, idle, and client-disconnect settings bound server-side cleanup. Scratch artifacts are removed on normal exit and handled failures. If the process is killed abruptly, an orphaned `duckbridge-native-*` temporary directory may need cleanup after verifying that its worker has exited. The permanent workspace retains its previous committed publication.

## Execution and recovery

Each Raw extraction runs in a PostgreSQL read-only REPEATABLE READ transaction with explicit projections. psycopg uses a named cursor and bounded fetch batches. Native extraction reconciles worker rows against imported staging rows. `count_mode: EXACT` independently counts the source in the same snapshot and adds a source scan. `NONE` skips the source count. Existing `exact_count: true/false` remains supported when `count_mode` is omitted. Each dataset has an independent source snapshot.

DuckBridge acquires the workspace writer lock and opens the native file for writing before opening any source connection. A competing DuckBridge writer exits busy immediately. An unexpected native reader triggers bounded file-open retries. The reader remains connected, and the busy invocation creates no run record because it cannot write the catalog.

The runner builds temporary, run-scoped tables and checks them before publishing. All stable table replacements, per-table publication markers, and the successful run record commit together. A blocking quality failure or an exception inside publication rolls back all changes. The runner then records sanitized failure diagnostics and available statistics in a separate transaction. A process exit releases the writer lock and DuckDB recovers the last committed state. The next writer marks any surviving `running` record as `abandoned`. Temporary staging disappears with the connection. After a commit error, consult history and the publication markers for the durable outcome before retrying.

Read the file through separate read-only DuckDB connections during ETL downtime. Open it for the shortest practical session and close readers before the scheduled refresh. See the [architecture](docs/ARCHITECTURE.md) and [roadmap](docs/ROADMAP.md) for the wider design.

## Run the synthetic demonstration

From the repository root, activate the wheel environment and start the PostgreSQL 15 fixture. The helper generates disposable credentials and binds PostgreSQL to a randomly assigned loopback port. It exports the reader DSN for the current Bash shell.

```bash
source examples/synthetic/local-env.sh
duckbridge --config examples/synthetic/config.yaml config validate
duckbridge --config examples/synthetic/config.yaml plan
duckbridge --config examples/synthetic/config.yaml init
duckbridge --config examples/synthetic/config.yaml run
duckbridge --config examples/synthetic/config.yaml run
duckbridge --config examples/synthetic/config.yaml history --limit 2
```

| Synthetic relation | PostgreSQL rows | DuckDB rows |
| --- | ---: | ---: |
| Customers → `raw.customers` | 12 | 12 |
| Products → `raw.products` | 8 | 8 |
| Orders → `raw.orders` | 36 | 36 |
| Order items → `raw.order_items` | 108 | 108 |
| `silver.order_items` | | 108 |
| `gold.customer_sales` | | 12 |

Query `examples/synthetic/state/analytics.duckdb` in read-only mode to inspect the native results. Run `docker compose down -v` when finished to remove the synthetic PostgreSQL container and its volume. The local DuckDB file retains data and history.

## Verification

```bash
python -m pip install -e '.[test]'
ruff check .
mypy src
python -m pytest tests/unit
source examples/synthetic/local-env.sh
python -m pytest tests/integration
python -m build --wheel
bash tests/wheel-smoke.sh dist/*.whl
```

The original Phase 1 verification passed 26 unit tests and 10 integration tests. The native extraction increment passed 51 tests on Python 3.12.14 and PostgreSQL 15.20, including exact-snapshot, statement and elapsed timeouts, Ctrl-C, and abrupt runner termination. It exercised identical reruns, blocking quality rollback, rollback after staging changed Gold data immediately before commit, recovery after writer termination, and separate-process reader and writer contention. A reader remained queryable after the runner exhausted its 250 ms file-open budget, and a new refresh succeeded after the reader closed.

The verification workflow also builds the pinned native test extension and exercises both native engines. Set `DUCKBRIDGE_TEST_POSTGRES_EXTENSION` to the reviewed local artifact to run those profiles and the native installed-wheel smoke. The integration profile skips when `DUCKBRIDGE_SYNTHETIC_DSN` is unset and requires the isolated Compose role and loopback database when set. The wheel smoke installs into a fresh environment outside the checkout and exercises all five CLI operations against the same fixture.

## Synthetic extraction benchmark

The earlier isolated three-run-per-case benchmark measured median extraction of 495.504 s for psycopg, 1.051 s for ATTACH, and 1.142 s for `postgres_query` at one million rows. Those values are from the extraction prototype. The retained benchmark uses the packaged extractor and includes the native worker and scratch handoff, so treat its timings as a new series.

With the isolated Compose fixture running, seed the additional benchmark tables and measure all three paths at 100,000 and 1,000,000 rows:

```bash
docker compose exec -T postgres psql -X -v ON_ERROR_STOP=1 -U postgres -d duckbridge_synthetic < examples/benchmark/seed.sql
python examples/benchmark/benchmark.py --extension "$DUCKBRIDGE_TEST_POSTGRES_EXTENSION" --allow-unsigned-local-build
```

The runner defaults to three serial repetitions per case, reports elapsed time, throughput and parent/worker RSS, and checks the complete output against psycopg. It uses fresh destination files and warm source caches. A one-repetition 100,000-row smoke of the packaged paths matched all rows and measured 72.27 s for psycopg, 1.05 s for ATTACH, and 1.07 s for `postgres_query` through staging and import. Use `--rows 100000 --repetitions 1` for a shorter smoke run.

## Phase 1 limits

- PostgreSQL 15.20 and Linux local filesystem behavior are qualified by the synthetic test suite. Cross-database snapshot consistency, shared filesystems, additional OS or server versions, backup/restore drills, and production-scale resource qualification require separate validation.
- Extraction is bounded by rows per fetch and by source timeouts. Individual rows can be large, database buffer memory is outside the Python batch budget, and the elapsed extraction guard checks between operations. DuckDB's memory setting does not cap the process RSS. A trusted DSN should specify a single server without multi-host failover.
- A full refresh replaces configured tables. Remove obsolete tables explicitly during a controlled workspace change. Changing a published table's schema requires downstream coordination. Workspace initialization applies the additive catalog migration to v3.
- CDC, automatic hard-delete detection for incremental sources, alternate storage, PostgreSQL Gold materialization, and Quack remain out of scope. See the optional [PostgreSQL Gold serving guide](docs/SERVING.md) and [scheduler guide](docs/SCHEDULING.md).

See the [production adoption guide](PRODUCTION_ADOPTION.md) and [feature-freeze qualification](docs/QUALIFICATION.md) for end-to-end scale measurements, failure evidence, and deployment gates.
