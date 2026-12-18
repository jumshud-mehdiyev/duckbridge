# Installation, compatibility, and upgrades

Follow the [synthetic quickstart](../README.md#synthetic-quickstart) to build the source checkout and install `duckbridge_etl-0.3.0-py3-none-any.whl` into a clean Python 3.12 environment. The distribution is `duckbridge-etl`, the import is `duckbridge`, and the CLI commands are `duckbridge` and `duckbridge-worker`.

| Component | Qualified version or scope |
| --- | --- |
| Python | 3.12, Linux amd64 with local POSIX locking |
| Native runtime | DuckDB 2.0.1 |
| PostgreSQL source and metadata | PostgreSQL 15.20 synthetic profile |
| Python drivers and configuration | psycopg and psycopg-binary 3.3.10, PyYAML 6.0.2, Pydantic 2.11.9 |
| Configuration and catalogs | YAML v1, native catalog v5, PostgreSQL migrations 001–004 |
| Native scanner | Pinned source-built local artifact verified by digest. Signed production artifact unqualified. |
| PostgreSQL Gold serving | PostgreSQL 15.20, duckdb_fdw 2.0.2 with libduckdb 2.0.1, read-only same-inode mount |
| Pooling and scheduling | PgBouncer 1.18.0 session and transaction modes tested. Cron/systemd examples use the one-shot worker. Airflow runtime unqualified. |

Other versions, OS/architectures and shared or network filesystems require separate qualification. Native and FDW artifacts are deployed separately. See [native build instructions](ARCHITECTURE.md) and [FDW installation](SERVING.md).

## Upgrade from a pre-release checkout

The v0.1.1 to v0.2.0 upgrade uses the same YAML version, native catalog and PostgreSQL migration set. The optimized full refresh applies the existing publication contract.

1. Stop triggers and workers. Drain or reconcile unfinished requests and coordinate read transactions before taking the workspace lock.
2. Back up the checkpointed, closed native file and PostgreSQL metadata together. Record workspace UUID, current publication IDs, receipts and catalog versions. Test restores in an isolated location.
3. Install the candidate wheel in a separate environment and run `python -m pip check`. In metadata mode run `duckbridge metadata init` once under the migration role. The migrator verifies the existing migration checksums and applies pending migrations transactionally. Standalone `duckbridge --config PATH init` upgrades supported local catalog versions under the workspace lock.
4. Validate YAML or the active frozen revision, preview the plan, and run a known fixture. Existing v0.1.0 change checkpoints retain their watermark but require a [verified-source rebuild](STRATEGIES.md#verify-source-identity-and-rebuild) before advancing. Verify row counts, checkpoints, receipt parity and idempotency. Resume workers only after existing claims are reconciled. Validate optional serving separately.
5. To roll back, stop workers again and restore the compatible wheel and matched pre-upgrade snapshots. Reconcile outstanding requests before resuming. Keep the new state for audit. Avoid downgrading an already migrated file in place.

Use restrictive ownership, least-privilege PostgreSQL roles and runtime secret injection. The [security guide](SECURITY.md) and [adoption guide](../PRODUCTION_ADOPTION.md) cover isolation and recovery.

## Workspace configuration and quality

[The synthetic configuration](../examples/synthetic/config.yaml) is a runnable v1 reference. The workspace path resolves relative to the YAML file unless it is absolute. Set `busy_timeout_ms` for file-open wait, `threads` and `memory_mb` for DuckDB, and `spill_mb` for the temporary directory beside the workspace. Put workspace state in a directory owned by the runner with restricted permissions. Keep its `.lock` file in place across runs. For multiple scheduled invocations, use the same canonical workspace path on one host.

Each `sources` entry names a runtime environment variable holding a psycopg DSN. Use a single isolated PostgreSQL endpoint per DSN and a role with only database connect, schema usage, and select grants. Configure `batch_size`, `connect_timeout_s`, `statement_timeout_s`, `idle_timeout_s`, and `extraction_timeout_s` per source. Datasets run sequentially. Workspace and source connection ceilings default to one. Native extraction accepts a source ceiling up to the workspace ceiling, with a maximum of eight. EXACT requires a source ceiling of one. psycopg always opens one connection. A validated configuration requires no database credentials until extraction.

A Raw dataset declares `extract.connection`, `schema_name`, `table`, and an explicit list of columns. PostgreSQL built-in scalar types supported by Raw are boolean, smallint, integer, bigint, real, double precision, text/char/varchar, date, timestamp with or without time zone, and fixed-precision numeric representable by the declared DuckDB decimal. Expose other types through a source-owned view that casts each projected field to a supported type. Each mapping has a `source` field, `target` name, DuckDB `type`, and optional `nullable` flag (default true). Silver and Gold supply a SQL path and name their upstream dataset IDs in `depends_on`. Their queries refer to those IDs as unqualified relations. The runner binds them to staged candidates and applies the mapped casts and column names. For example, the Silver query emits `line_total`, which the metadata publishes as `net_amount DECIMAL(14,2)`.

SQL files must be relative to the config directory and contain one SELECT statement. Keep configuration and reviewed SQL under change control. DuckDB disables external access and extension install/autoload for validation, transformation, and quality SQL. Dependency and syntax checks run before source access. Source schema checks and SQL binding against actual columns run during execution.

Quality rule IDs are unique within each dataset:

- `not_null` checks rows for NULL in any configured column. Mapping `nullable: false` always blocks on NULL and adds a native NOT NULL constraint to the publication.
- `unique` checks configured columns as a composite key and reports the number of duplicate groups. NULLs group together. Pair with a nullability check for non-nullable keys.
- `row_count` checks inclusive `minimum` and/or `maximum` bounds.
- `sql` reads the staged dataset as `candidate` and returns one nonnegative integer violation count. Zero passes.
- Rules block by default. Set `blocking: false` to retain a failed check as a warning on a successful run.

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

## Prepared offline archive

For an operator-built local-use bundle, follow the [Linux archive installer and setup guide](INSTALL_ARCHIVE.md). It covers offline installation, source discovery, scheduling templates, upgrades, and rollback. Binary redistribution remains subject to the dependency license review.

The v0.2.0 to v0.3.0 upgrade keeps the same catalog and migrations. Pause schedules and back up matched state. Guided incremental YAML can contain `expected_identity`, which the released v0.2.0 CLI cannot parse. Restore compatible configuration along with workspace and catalog state when rolling back.
