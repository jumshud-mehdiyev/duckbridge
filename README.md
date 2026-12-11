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
| `init` | Create the local file and initialize catalog version 1 under the writer lock. |
| `run` | Initialize if needed, refresh every configured dataset, and atomically publish the results. |
| `history` | Read run status, timestamps, duration, digests, engine versions, dataset counts, and rule results. |

| Exit code | Meaning |
| --- | --- |
| 0 | Command succeeded |
| 2 | CLI usage error or invalid configuration |
| 3 | Workspace, extraction, transformation, quality, or publication failure |
| 4 | Another DuckBridge writer owns the workspace, or a native file lock outlasted the writer's retry budget |

[The synthetic configuration](examples/synthetic/config.yaml) is a runnable v1 reference. The workspace path resolves relative to the YAML file unless it is absolute. Set `busy_timeout_ms` for file-open wait, `threads` and `memory_mb` for DuckDB, and `spill_mb` for the temporary directory beside the workspace. Put workspace state in a directory owned by the runner with restricted permissions. Keep its `.lock` file in place across runs. For multiple scheduled invocations, use the same canonical workspace path on one host.

Each `sources` entry names a runtime environment variable holding a psycopg DSN. Use a single isolated PostgreSQL endpoint per DSN and a role with only database connect, schema usage, and select grants. Configure `batch_size`, `connect_timeout_s`, `statement_timeout_s`, `idle_timeout_s`, and `extraction_timeout_s` per source. Phase 1 operates sequentially with a connection limit of one for the workspace and each source. A validated configuration requires no database credentials until extraction.

A Raw dataset declares `extract.connection`, `schema_name`, `table`, and an explicit list of columns. PostgreSQL built-in scalar types supported by Raw are boolean, smallint, integer, bigint, real, double precision, text/char/varchar, date, timestamp with or without time zone, and fixed-precision numeric representable by the declared DuckDB decimal. Expose other types through a source-owned view that casts each projected field to a supported type. Each mapping has a `source` field, `target` name, DuckDB `type`, and optional `nullable` flag (default true). Silver and Gold supply a SQL path and name their upstream dataset IDs in `depends_on`. Their queries refer to those IDs as unqualified relations. The runner binds them to staged candidates and applies the mapped casts and column names. For example, the Silver query emits `line_total`, which the metadata publishes as `net_amount DECIMAL(14,2)`.

SQL files must be relative to the config directory and contain one SELECT statement. Review SQL as trusted project code. DuckDB disables external access and extension install/autoload for validation and execution. Dependency and syntax checks run before source access. Source schema checks and SQL binding against actual columns run during execution.

Quality rule IDs are unique within each dataset:

- `not_null` checks rows for NULL in any configured column. Mapping `nullable: false` always blocks on NULL and adds a native NOT NULL constraint to the publication.
- `unique` checks configured columns as a composite key and reports the number of duplicate groups. NULLs group together. Pair with a nullability check for non-nullable keys.
- `row_count` checks inclusive `minimum` and/or `maximum` bounds.
- `sql` reads the staged dataset as `candidate` and returns one nonnegative integer violation count. Zero passes.
- Rules block by default. Set `blocking: false` to retain a failed check as a warning on a successful run.

## Execution and recovery

Each Raw extraction runs in a PostgreSQL read-only REPEATABLE READ transaction, using explicit projections, a named cursor, and bounded fetch batches. Raw staging counts always reconcile against streamed rows. Opt in to `exact_count: true` for a source count in the same snapshot. Exact counts add a source scan. Each table has an independent snapshot.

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

The Cloud verification on Python 3.12.14 and PostgreSQL 15.20 passed 26 unit tests and 10 integration tests. It exercised identical reruns, blocking quality rollback, rollback after staging changed Gold data immediately before commit, recovery after writer termination, and separate-process reader and writer contention. A reader remained queryable after the runner exhausted its 250 ms file-open budget, and a new refresh succeeded after the reader closed.

The verification workflow runs the same profiles for pull requests to `main`. The integration profile skips when `DUCKBRIDGE_SYNTHETIC_DSN` is unset and requires the isolated Compose role and loopback database when set. The wheel smoke installs into a fresh environment outside the checkout and exercises all five CLI operations against the same fixture.

## Phase 1 limits

- PostgreSQL 15.20 and Linux local filesystem behavior are qualified by the synthetic test suite. Cross-database snapshot consistency, shared filesystems, additional OS or server versions, backup/restore drills, and production-scale resource qualification require separate validation.
- Extraction is bounded by rows per fetch and by source timeouts. Individual rows can be large, database buffer memory is outside the Python batch budget, and the elapsed extraction guard checks between operations. DuckDB's memory setting does not cap the process RSS. A trusted DSN should specify a single server without multi-host failover.
- A full refresh replaces configured tables. Remove obsolete tables explicitly during a controlled workspace change. Changing a published table's schema requires downstream coordination. Catalog v1 supports initialization and checking the current version.
- Phase 1 has no incremental loading, CDC, replay, source retry orchestration, alternate storage, PostgreSQL Gold serving or materialization, or scheduler integration. A system timer or cron can invoke the standalone CLI.
