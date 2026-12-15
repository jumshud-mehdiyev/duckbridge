# Advanced ETL strategies

The YAML compiler also validates PostgreSQL metadata revisions. Import and activate revised YAML with the metadata CLI, or run it standalone. Engine, load type, and strategy are separate fields with a compatibility matrix. Existing STANDARD full refresh continues to support psycopg, native ATTACH, and reviewed `postgres_query`. The change extraction strategies use the psycopg engine in this increment. DATE_BATCH is a transformation strategy and can consume a dependency built by any supported engine.

## INCREMENTAL

Add this policy to a Raw dataset's existing `extract` mapping. Watermarks and keys refer to mapped **target column names**.

```yaml
engine: psycopg
load_type: INCREMENTAL
strategy: STANDARD
count_mode: EXACT
incremental:
  watermark: updated_at
  keys: [customer_id]
  start_at: "2025-01-01T00:00:00Z"
  mode: upsert
  lookback_days: 2
  max_window_days: 7
  deletes: ignore
```

- Map a physical PostgreSQL `NOT NULL` timestamptz column to a non-null TIMESTAMPTZ field. Keys must map to non-null columns. The source contract requires one current row per stable key. Duplicate incoming keys abort the publication. Timestamp ties are ordered by the configured key columns.
- The effective window is inclusive on both ends. It starts at `start_at` for bootstrap and at the saved cutoff minus lookback on subsequent runs, floored at `start_at`. The upper bound is the source transaction timestamp, optionally capped by `max_window_days` from the previous cutoff or bootstrap start. A single read-only REPEATABLE READ transaction obtains the cutoff and runs the scan and optional EXACT count. Including the cutoff on the next run makes boundary replay safe. A regressing source clock aborts.
- In append mode an identical key replay is ignored and a changed existing key aborts. In upsert mode the source replaces the key if its watermark is equal to or newer than the published one. Older images cannot overwrite newer data. Source updates must preserve the key and stamp changes in time for the configured lookback.
- Hard deletes are ignored. A retained source soft-delete marker can travel as a mapped field. Rebuild under a maintenance procedure when an authoritative delete or an update outside the supported window must be applied. This strategy reads snapshots and has no CDC guarantee. A transaction that commits late with a timestamp older than the lookback can be missed. Index the source timestamp and stable key and check the scan plan.

## STATIC_MUTABLE

Use a stable, non-null TIMESTAMPTZ partition column. It represents age, so updates to a mutable record must leave this field unchanged.

```yaml
engine: psycopg
load_type: FULL_REFRESH
strategy: STATIC_MUTABLE
count_mode: EXACT
static_mutable:
  partition_column: occurred_at
  keys: [event_id]
  start_at: "2025-01-01T00:00:00Z"
  mutable_days: 7
  lookback_days: 2
  empty_mutable: error
```

The source transaction timestamp minus `mutable_days` (24-hour periods) is the partition boundary. History strictly precedes that boundary. The mutable slice starts at the boundary and runs through the snapshot timestamp. Future-dated rows wait until the snapshot reaches them. The next run reads from the previous boundary minus lookback, floored at `start_at`. This captures aging rows, recent late historical inserts and the full current mutable slice in one consistent snapshot.

New historical keys are appended. Historical records already published remain immutable. A replayed historical key with changed values or any observed existing key with a changed partition aborts. The current mutable slice is authoritative, so absence removes a record that is still mutable. If a previously mutable key should age into history but is missing from the source snapshot, the run aborts instead of dropping it. Retain source rows through the promotion window. Historical deletes are ignored. Late arrivals older than the lookback require repair. An empty mutable slice fails by default. Set `empty_mutable: allow` to accept a genuinely empty slice while retaining the promotion check.

## DATE_BATCH

Use one declared dependency with a DATE, TIMESTAMP, or TIMESTAMPTZ column. Set batch width, the maximum number of batches, and the policies for empty inputs and NULL dates.

```yaml
transform_strategy: DATE_BATCH
depends_on: [raw_orders]
sql: sql/day_orders.sql
date_batch:
  relation: raw_orders
  date_column: ordered_at
  batch_days: 7
  max_batches: 1000
  null_dates: include
  empty: allow
```

Use one literal filter slot in the SQL file:

```sql
SELECT order_id, ordered_at FROM raw_orders WHERE {{batch_filter}}
```

DuckBridge accepts a single row-local projection with simple identifiers and optional aliases. JOIN, DISTINCT, aggregates, windows, LIMIT and additional predicates are outside the validated grammar. Use STANDARD for those shapes. It calculates a date range once and inserts from half-open `[start, end)` calendar-day slices in UTC. `null_dates` accepts `error`, `skip` or `include` (one separate NULL slice). `empty` accepts `allow` or `error`. The complete candidate passes the ordinary dataset rules before publication. Output row order is unspecified. Tests and the benchmark compare full row multisets against a STANDARD projection. An unsorted large input can incur repeated reads when the storage engine cannot prune the date ranges.

Successful run history includes per-batch intervals, inserted rows, duration, and DuckDB memory and spill snapshots. The records are committed with publication and do not provide live or failed-attempt batch telemetry. The benchmark samples process and storage peaks separately.

## Atomicity and recovery

Change extractors stage their bounded source window, reconcile counts, and merge into Raw inside the original workspace transaction. They avoid cloning the unchanged historical table. Downstream SQL sees the transaction's candidate Raw state. All dataset changes, the cutoff, and the append-only publication receipt commit together. Source statements, timeouts, rule failures, incompatible changes, and interrupted runs preserve the last committed data and checkpoint. Retrying selects a new consistent snapshot and always starts from the last committed cutoff.

A prior target without a matching checkpoint or a changed identity, key, partition policy, or mapping fails closed. Tuning count mode, lookback, maximum window and empty policy does not reset the cutoff. Do not repoint a source DSN reference to a different logical source while reusing a checkpoint. Use a fresh workspace for a rebuild, validate it, then switch consumers under maintenance control. Back up and restore data and checkpoints together. A deliberate STANDARD full refresh of the same target replaces its contents and clears that target's change checkpoint. Enabling a change strategy again requires deliberate bootstrap in a fresh workspace. Metadata requests that lose acknowledgment still follow the receipt reconciliation workflow.

The DuckDB writer upgrades supported older native catalogs to v5 transactionally. PostgreSQL `duckbridge metadata init` applies migrations 001–004, including transform options. Extraction policy already uses revision-scoped JSON. The digest for an existing STANDARD revision remains stable.

## Synthetic benchmark and adoption

Run the packaged paths against the isolated PostgreSQL 15 fixture:

```bash
source examples/synthetic/local-env.sh
python examples/benchmark/strategies.py
```

The script uses 100,000 and 1,000,000 synthetic rows with decimal and nullable text fields, an indexed timestamp/key, a 1% changed slice, and equivalent STANDARD versus DATE_BATCH projections from the same starting data. It reports runtime, peak worker RSS, sampled spill, final database growth, sampled database-plus-WAL size, and observed PostgreSQL sessions. Measurements are local samples and have no production SLA.

Observed on Linux x86-64, PostgreSQL 15.20, Python 3.12.14 and DuckDB 2.0.1 with two DuckDB threads, a 256 MiB memory setting, and a 256 MiB spill limit. One measured run per case. Source caches were warm. PostgreSQL connection, DB/WAL size and spill peaks were sampled at 5 ms intervals. Runtime includes extraction, validation and commit. The transformation comparison starts from independent copies of the same synthetic checkpointed workspace.

| Rows | Case | Seconds | Peak RSS MiB | Database growth MiB | Peak DB + WAL MiB | Peak spill MiB | Peak PG connections |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 100,000 | Incremental bootstrap | 1.322 | 132.0 | 6.01 | 12.40 | 0.00 | 1 |
| 100,000 | Incremental upsert (1%) | 0.183 | 103.7 | 2.75 | 8.79 | 0.00 | 1 |
| 100,000 | Static/mutable bootstrap | 1.117 | 135.0 | 6.01 | 12.40 | 0.00 | 1 |
| 100,000 | Mutable refresh (1%) | 0.146 | 102.2 | 2.75 | 8.84 | 0.00 | 1 |
| 100,000 | STANDARD projection | 0.331 | 125.5 | 3.00 | 17.38 | 0.00 | 1 |
| 100,000 | DATE_BATCH projection | 0.344 | 151.3 | 3.50 | 17.88 | 0.00 | 1 |
| 1,000,000 | Incremental bootstrap | 9.576 | 264.8 | 24.51 | 24.53 | 0.00 | 1 |
| 1,000,000 | Incremental upsert (1%) | 0.222 | 151.3 | 2.75 | 27.32 | 0.00 | 1 |
| 1,000,000 | Static/mutable bootstrap | 9.257 | 246.5 | 24.26 | 24.28 | 0.00 | 1 |
| 1,000,000 | Mutable refresh (1%) | 0.238 | 151.3 | 2.75 | 27.73 | 0.00 | 1 |
| 1,000,000 | STANDARD projection | 0.794 | 231.5 | 21.25 | 48.53 | 0.00 | 1 |
| 1,000,000 | DATE_BATCH projection | 1.042 | 233.1 | 29.50 | 56.78 | 0.00 | 1 |

At one million rows the 1% changes completed in about 0.22–0.24 s after 9.26–9.58 s bootstraps. These compare steady-state work with an initial load on this fixture. DATE_BATCH matched STANDARD row for row but took 1.04 s versus 0.79 s and used slightly more peak RSS. The seven-day slices did not improve this projection's measured resource use.

For adoption in another ETL framework, start with bounded batch inserts and an indexed incremental window for a dataset with stable keys and a verified source clock. Pilot it in parallel to the existing full refresh and compare full keyed results across late updates, ties and retries. Keep the target and its checkpoint in one transaction, or qualify a separate receipt/reconciliation protocol before using a different storage engine. Require a tested full-refresh rollback that restores data and checkpoint together. Use the static/mutable split only when the source retains rows long enough for promotion and history is immutable. Adopt DATE_BATCH only after proving equivalent output and an actual resource benefit for the workload. Avoid replacing a simpler STANDARD projection solely to enable batching.


## Verify source identity and rebuild

In each PostgreSQL database used for INCREMENTAL or STATIC_MUTABLE, have the source owner provision a stable, randomly generated UUID. Assign a distinct UUID to each independent logical source. Grant the extract role read access only. The following is an example for an approved source database. Generate and retain its UUID with the source's deployment records.

```sql
CREATE SCHEMA duckbridge_source;
CREATE TABLE duckbridge_source.identity (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    source_id uuid NOT NULL
);
INSERT INTO duckbridge_source.identity (source_id) VALUES (gen_random_uuid());
GRANT USAGE ON SCHEMA duckbridge_source TO extract_reader;
GRANT SELECT ON duckbridge_source.identity TO extract_reader;
```

DuckBridge checks the marker in the same read-only snapshot as the change scan and persists the UUID with the cutoff. It never stores the DSN or credentials in the checkpoint. Credential rotation is supported when the role can still read the same marker. Failover is supported only to a continuation of the same logical source with the same marker and sufficient retained history for the existing cutoff and lookback. The marker establishes identity, so operators still need to verify replica catch-up and continuity before switching. Assign a new UUID to an independent restore, clone, or replacement database serving a different logical source.

An existing v0.1.0 checkpoint retains its watermark and original data after upgrade, with an unverified source identity. A change run stops with `legacy_checkpoint_requires_rebuild`. A different UUID stops with `source_identity_mismatch`. Both failures preserve the prior publication. No automatic identity adoption or checkpoint deletion is performed.

For a rebuild, pause writers and take matched native and metadata backups. Bootstrap the reviewed pipeline against the approved source into a **new** workspace and, when using control-plane orchestration, a **new** metadata database. Start early enough to reconstruct the complete required history. Compare counts, keys, Gold results and receipts, then cut over readers and worker configuration during maintenance. Keep the former workspace and metadata read-only for rollback. Restore the former configuration and pair together if verification fails. Never copy a checkpoint by itself or edit its identity to bypass validation. Catalog v5 requires this updated binary. Binary rollback requires the corresponding pre-upgrade workspace and metadata backup.

DATE_BATCH retains a half-open upper bound for the 9999-12-31 sentinel by computing an otherwise unrepresentable Python bound in DuckDB. The exact upper date is persisted in native batch metrics.
