# Architecture decisions

| Decision | Status | Rationale |
| --- | --- | --- |
| Native DuckDB tables for all layers | Adopt | One local file holds analytical tables, checkpoints and audit. Publish them together without a storage interface or separate delivery service. |
| Off-hours batch and single writer | Adopt | A stable OS lock prevents overlapping runners. DuckDB file locking detects unexpected readers. Bounded wait and a busy exit preserve the reader and the previous publication. |
| Versioned YAML and trusted SQL | Adopt | Typed metadata and a deterministic DAG support repeatable runs and straightforward Git review. |
| Bounded-lateness incremental upserts | Adopt for Phase 2 | Replay a bounded window and apply keyed changes. Use explicit tombstones or a complete refresh for deletes. Sources outside the cursor contract need full refresh or a future change feed. |
| Scheduler-neutral CLI | Adopt | Cron or a system timer can run the CLI. Airflow can invoke the same entry point as an optional integration. |
| Direct PostgreSQL access to native Gold | Opt-in local qualification | PostgreSQL 15 and duckdb_fdw 2.0.2 linked against libduckdb 2.0.1 query the native Gold file. See [Gold serving](SERVING.md) for verified behavior and deployment limits. |

## Native Gold serving candidates

| Approach | Evidence and limitation |
| --- | --- |
| Third-party duckdb_fdw | Upstream documents a native file via the server database option. Its retained connection mode can hold a write lock, so a documented file option alone is insufficient. Verify actual read-only opening, release behavior for long-lived PostgreSQL sessions and Gold-only privileges. |
| pg_duckdb or equivalent foreign-table integration | Consider only a pinned release that demonstrates external native-file reads at runtime. Parquet reads and DuckDB reading PostgreSQL do not establish this ability. PostgreSQL built-in file_fdw supports COPY formats and does not open DuckDB catalogs. |
| Native DuckDB client | Supported deployment design for consumers able to read the file directly outside ETL, subject to pinned-version validation. Provides a fallback analytical endpoint if PostgreSQL qualification fails. |

Begin with a pinned `duckdb_fdw` release on an isolated local PostgreSQL 15 test instance and a synthetic native DuckDB workspace. Require a read-only file mount and real read-only engine connections, access only to predefined Gold foreign tables, and release of file handles after a query or a documented transaction boundary. Test session pooling and idle backends. Hold a query during ETL startup and verify the runner exits busy within its budget without ending the query. Then verify the writer can open, publish and close, and a new PostgreSQL query sees committed results. Test the reverse handoff while ETL owns the file.

Check nulls, decimals, timestamps, key filters and aggregates against native queries. Confirm forbidden writes, arbitrary path and SQL execution, and Raw/Silver access are denied to the serving role. Verify zero persistent PostgreSQL Gold rows and no exported file copy. Benchmark selective and aggregate queries on a fixed synthetic fixture with measured plans, p95 latency and peak RSS. Set workload-dependent thresholds relative to native DuckDB before measuring. Record exact versions, fixture, limits, and pass/fail evidence. A failure leaves serving unqualified and does not block the core.

References [DuckDB concurrency](https://duckdb.org/docs/stable/connect/concurrency), [duckdb_fdw upstream](https://github.com/alitrack/duckdb_fdw), [pg_duckdb upstream](https://github.com/duckdb/pg_duckdb), [PostgreSQL file_fdw](https://www.postgresql.org/docs/15/file-fdw.html).

## Possible future extensions

Parquet Gold could support independent readers if a concrete deployment needs that model. PostgreSQL materialization could serve installations that require local PostgreSQL tables and accept persistent duplication. Both require a new design decision. The current design includes no Parquet adapters, manifests, versioned file publication, retention mechanisms, storage abstractions, object storage or Lakehouse integrations.
