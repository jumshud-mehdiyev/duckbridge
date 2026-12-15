# DuckBridge production adoption

DuckBridge publishes native DuckDB tables under one exclusive writer. The isolated qualification used Linux amd64, Python 3.12, PostgreSQL 15.20 and DuckDB 2.0.1. Start with a synthetic mirror of the expected workload and set runtime, storage, contention and recovery budgets before scheduling production jobs.

## Adoption order

1. **Introduce atomic publications and stable request keys.** Stage and validate the publication group. Commit native tables, checkpoints and the append-only receipt together. Mirror the receipt into the control database after commit. During rollback, stop writers and restore a matched native and control snapshot. Confirm the older software understands the catalog and checkpoint formats before downgrading.
2. **Use bounded psycopg streaming as the compatibility baseline.** Project explicit columns, apply typed inserts in batches, and set connection, statement and elapsed time budgets. EXACT adds a source count under the dataset's repeatable-read snapshot. Separate Raw datasets retain separate source snapshots. Revert an extraction engine by activating a new revision with the same columns and validated results.
3. **Tune resource limits against the exact analytics workload.** Reserve space for live tables, WAL, scratch, native-file import and DuckDB spill. The DuckDB buffer limit does not cap process RSS. Keep joins and global distinct counts in STANDARD. Consider DATE_BATCH only for supported single-input projections when measurements support it.
4. **Adopt the one-shot worker after rehearsing restore.** Use stable upstream correlation keys, exclusive claims and bounded retries for known diagnostic codes. Consult PARTIAL receipts before advancing the queue. To roll back scheduling, stop triggers, reconcile active attempts, and resume manual calls using the same request keys.
5. **Pilot optional native extraction and serving separately.** Native extraction uses an isolated helper and a scratch handoff. Use explicit latency and availability budgets for FDW Gold. Favor narrow lookups and pushed summaries. To roll back serving, disable triggers and consumer grants, reconcile outstanding receipts, and retain native data and audit.

## Qualification boundaries

| Capability | Classification | Boundary |
| --- | --- | --- |
| Full refresh, checkpointed strategies, transactional publication, metadata, and one-shot orchestration | Qualified within tested conditions | Synthetic PostgreSQL 15 and local POSIX workspace. Typed extraction, exact results, rollback, retries and receipt reconciliation. |
| Native extraction with the reviewed local artifact | Experimental | Pinned source build, explicit local opt-in and digest verification. |
| Signed production native extension | Blocked | Cloud proxy rejected the extension endpoint. A compatible signed artifact and approved supply chain remain deployment prerequisites. The unsigned opt-in stays local and scoped to the helper. |
| Local PostgreSQL Gold and scoped pooling | Qualified within tested conditions | PostgreSQL 15.20, FDW 2.0.2, libduckdb 2.0.1, read-only same-inode mount, cooperative sessions and the previously qualified PgBouncer modes. |
| Guaranteed FDW lock release for arbitrary analysts | Blocked on stock FDW | The retention GUC is USERSET. Tests observed the analyst override after an explicit parameter SET revocation. Role defaults likewise remain overridable. A reviewed build using PGC_SUSET with retention off, or a constrained query interface without direct analyst SQL, would require separate qualification. |
| 50-million-row ETL and controlled cold-cache results | Blocked in this environment | Insufficient safe storage headroom and no cache reset. |
| Production HA, shared-network storage, managed deployments, coordinated multi-store recovery | Experimental | Exercise the actual backup, mount, extension, pool and failure topology before adoption. |
| Quack, Parquet and physical PostgreSQL Gold | Out of scope | Native DuckDB remains authoritative. |

## Recovery procedure

Pause writers, triggers and PostgreSQL serving catalog changes. Reconcile attempts whose workspace and control database are available. Checkpoint and close DuckDB before backing up the file. Dump PostgreSQL metadata while both databases are quiescent. Record the workspace UUID and publication IDs, and keep the backup pair together. Restore to a staging location with correctly mapped permissions. Compare Gold, checkpoints, receipts and request history. A repeated logical request must return the original result. Retain uncertain outcomes when only one side can be restored.

The disposable recovery drill restored a checkpointed DuckDB file and a PostgreSQL pg_dump into a new database. The restored request retained its run ID, 12 Gold rows, one incremental checkpoint and one native receipt. Replay created no publication. This covered a clean pair. Full-volume ENOSPC, point-in-time recovery and mismatched snapshots remain unqualified.

## Evidence to carry forward

At 1M heap rows, ATTACH completed in 2.46–2.83 seconds and vectorized psycopg in 7.84–7.89 seconds. At 10M generated rows the corresponding ranges were 19.91–24.22 seconds and 82.25–82.96 seconds. Exact Gold results matched. The 10M low-memory trial failed at the spill ceiling. Successful trials reached roughly 1.63 GiB process RSS, with about 119 MiB of sampled spill and 61 MiB of native scratch.

DATE_BATCH took longer for the supported Silver projection and increased storage in the tested shape. A separate cardinality-checked pre-aggregation query preserved exact Gold results and is a candidate for workloads that share its many-to-one join contract. [Qualification measurements](docs/QUALIFICATION.md)

## Reproduce

Use a disposable synthetic Compose fixture. The benchmark generates and removes the qual schema.

```bash
source examples/synthetic/local-env.sh
python examples/benchmark/qualification.py --rows 1000000 --source table \
  --extension "$LOCAL_REVIEWED_EXTENSION" --repetitions 2 --date-batch
python examples/benchmark/qualification.py --rows 10000000 --source view \
  --extension "$LOCAL_REVIEWED_EXTENSION" --memory 1536 --spill 192 --repetitions 2
```

The fixture uses skewed keys, nullable decimals and notes, variable UTF-8 width, a separate dimension, an exact join, grouped sums and exact distinct customer counts. The full ordered Gold results are compared by digest. At 1M the facts are a PostgreSQL heap. At 10M a PostgreSQL view generates the facts, so the source I/O profiles differ. Each trial creates a fresh native file, and OS and PostgreSQL caches remain uncontrolled. See the separate [Gold serving benchmark](docs/SERVING.md) for reader latency and pushdown.

## Adoption checks

| Improvement | Prerequisites and implementation | Verified benefit and validation | Risk and rollback |
| --- | --- | --- | --- |
| Atomic publication and receipts | One exclusive writer, stable request key and an engine-local transaction. Publish tables, checkpoints and receipt together, then acknowledge in metadata. | Inject a failure before commit and compare the Gold rows and checkpoint. Kill after commit, reconcile, then repeat the same request. The paired restore drill preserved 12 rows and the original publication. | A mismatched backup pair can leave the outcome uncertain. Drain workers and restore both matched snapshots together. |
| Typed batch inserts | A read-only source role, repeatable-read cursor, stable projections, and a bounded batch size. Transpose each batch into typed column vectors. | Compare a reference export to the candidate with EXCEPT ALL in both directions and check exact counts and types. Vectorized psycopg completed the measured 1M heap case in 7.84–7.89 s. These figures do not isolate the effect of vectorization. | Wide values amplify batch memory. Reduce batch size or revert to a prior reviewed extraction revision after results match. |
| Enforce bounded retries and drain readers | Use stable correlation keys and an exclusive scheduler claim. Keep writer retry limits and make the reader drain part of the deployment window. | Hold a reader transaction through the writer deadline, verify the reader still works, end the transaction, and rerun. Replay a request after a simulated acknowledgement failure and require one receipt. | Retry storms consume source capacity. Pause triggers, reconcile pending receipts, and resume manually with the original request keys. |
| Pre-aggregate a proven many-to-one join | Check the dimension key is non-null and unique using COUNT(*) = COUNT(DISTINCT key). Confirm unmatched-key and NULL semantics. Group facts on the join key before joining. | Compare both ordered results or run EXCEPT ALL both ways. One 10M warm-sequence test matched exactly and measured 125 ms versus 54 ms. Repeat in alternating order before sizing. | A fan-out join invalidates the rewrite. Retain the original SQL revision and reactivate it if cardinality or result comparison changes. |
