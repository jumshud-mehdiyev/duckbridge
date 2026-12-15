# PostgreSQL Gold serving

DuckBridge can register explicitly approved native Gold relations as PostgreSQL foreign tables. The supported design is opt-in, with one PostgreSQL serving database per revision and a shared local POSIX filesystem on one host. PostgreSQL accesses the live DuckDB file through a read-only directory mount and an FDW read-only engine connection. Gold rows stay in DuckDB. Use a dedicated PostgreSQL security boundary and an off-hours publication window.

## Build and install

The Linux amd64 qualification tuple is DuckDB writer **2.0.1**, PostgreSQL **15.20**, and **duckdb_fdw 2.0.2** at commit `4c444d19f80eace50bc09fa3ec766e8ca2cf667d`, compiled with official **libduckdb 2.0.1**. The earlier experiment with libduckdb 1.5.1 failed to open the writer's native storage format. Keep PostgreSQL and the runtime library isolated from other DuckDB extensions loaded into PostgreSQL.

```bash
bash scripts/build-serving-fdw.sh /tmp/duckbridge-fdw-artifacts
(cd /tmp/duckbridge-fdw-artifacts && sha256sum -c SHA256SUMS)
```

The isolated container build pins the input repository commit, base image digests, release archive digest and extracted library digest. Bookworm package updates may change compiler and PostgreSQL 15 development patch versions. Record those versions, output digests, provenance and approval in the deployment artifact registry. Use an administrator-controlled directory when verifying the manifest. The loader report must resolve the adjacent `libduckdb.so`. Install both shared libraries in the target's `pg_config --pkglibdir` and the control and SQL files in `$(pg_config --sharedir)/extension`. Restart or replace existing backends when changing native binaries. The Python wheel does not install FDW binaries.

1. Create a dedicated, non-superuser registrar login with no access to extraction or control-plane secrets on the serving system. The trusted DuckBridge process receives separate DSNs through its secret environment. Keep application login memberships, default grants and schemas under administrative control.
2. Initialize the native workspace. Give the PostgreSQL OS identity read and traverse access with a dedicated group or ACL. Mount the **directory** containing the live file read-only, including its sidecar names. Check the file's device and inode from the writer host and the serving namespace. Use the same host filesystem and locks, with no writable alias or file-copy synchronization.
3. Run [the provisioning SQL](../examples/serving/provision.sql) in the dedicated PostgreSQL database as an administrator. Supply the registrar role and the absolute, PostgreSQL-visible file path with `psql -v registrar=... -v native_path=...`. Check the loaded fingerprint reports `v2.0.1` and no peer runtime. Grant the NOLOGIN `gold_reader` role to approved login roles. Those logins must have no schema creation, FDW server usage, foreign table ownership, OS file roles, sensitive function execution, other data privileges or broader role membership. Review actual login privileges as well as the group grants. The disposable profile passed PgBouncer 1.18.0 session and transaction pooling with one pooled backend and client-side prepared statements disabled.
4. Store only the serving DSN environment variable **name** in metadata. The provisioned server must have exactly the approved path and `force_readonly=true`, with no user mapping, extensions, or external catalog options. The registrar can create approved foreign tables and grant SELECT. Analyst roles receive USAGE on the destination schema and SELECT on approved tables.

## Metadata workflow

```bash
duckbridge metadata init
duckbridge metadata import examples/synthetic/config.yaml --pipeline synthetic \
  --pipeline-options examples/serving/pipeline.yaml
duckbridge metadata activate --pipeline synthetic --revision "$revision"
duckbridge metadata run --pipeline synthetic --request-key demo-serving-001
duckbridge metadata serving validate --pipeline synthetic
duckbridge metadata serving refresh --pipeline synthetic
duckbridge metadata history --pipeline synthetic
```

Use a scratch workspace when running the synthetic example. Set `revision` from import output. The [pipeline example](../examples/serving/pipeline.yaml) declares the serving DSN reference, server-side path, reader role, and the approved dataset-to-destination mapping. Multiple foreign servers may be selected in one target if they all point to the approved native workspace. Existing metadata revisions with only descriptive mappings remain inactive for serving until a target is explicitly configured.

Serving compares ordered, case-sensitive column names, native types and nullability with SHA-256 signatures. PostgreSQL catalog inspection also checks foreign server, table and column options and declared shapes. First refresh registers a foreign table. An identical refresh preserves the object. With `allow_additive: true`, nullable columns appended in native order are exposed with `ALTER FOREIGN TABLE ADD COLUMN`, preserving the table's OID, existing grants and dependent objects. Existing PostgreSQL views retain their original column list. Without approval, appended columns can remain native-only until a later refresh. Renames, drops, type changes, reorderings and nullability changes to a guarded schema fail publication. The native guard reserves the full current mapped schema conservatively, including native-only columns seen during registration, so back out additive changes through a reviewed migration rather than reverting the native schema blindly.

Built-in mappings cover Boolean, signed integers, real and double precision, text, date, timestamps with and without time zone, and fixed decimal precision/scale. Nested and extension types are outside the contract. Use UTC for comparable timestamp display. Runtime validation checks the remote workspace UUID, the current publication IDs and one projected row per mapped relation. A UUID can be copied with a file, which is why the same-inode mount check is part of deployment. Validation acquires DuckBridge's workspace lock and briefly opens it for writer-side inspection. Schedule catalog changes and validation during maintenance windows.

## Transactions, recovery and availability

A serving-enabled publication reserves Gold schema guards in the same DuckDB transaction as data, checkpoints, and the publication receipt. The writer connection then closes while DuckBridge still holds the workspace lock and the PostgreSQL execution claim. A separate PostgreSQL transaction validates all mappings, applies changes and grants, and checks the live foreign projection. The control-plane receipt records the serving signatures and observed DuckDB publication IDs. There is no distributed commit. A run is `PARTIAL` until serving and metadata finalization are confirmed. History exposes `@serving` while the serving step is pending.

After a connection or catalog failure, restore access or repair the pre-provisioned server and run `duckbridge metadata reconcile --pipeline synthetic --request-key demo-serving-001`. The worker also reconciles unfinished requests before new claims. Reconciliation verifies the original DuckDB receipt and reapplies idempotent catalog operations. It does not extract again. Recover a missing file from the original mounted workspace or its consistent native backup, with the matching workspace identity and publication. A standalone writer that advances Gold during an unresolved serving run can supersede the required publication and require operator recovery. Coordinate standalone and scheduled execution against a served workspace.

When `duckdb_fdw.keep_connection=off`, release occurs at top-level PostgreSQL transaction end. Active readers and idle-in-transaction sessions retain the native lock. DuckBridge's busy timeout bounds the writer exit and never terminates analyst sessions. A reader attempting to start during an active writer can receive a lock error and should retry after publication. Use short read transactions, bounded PostgreSQL statement and idle-in-transaction timeouts, and a coordinated reader drain for planned write windows. Unmodified duckdb_fdw 2.0.2 makes `keep_connection` USERSET. A reader can override the default and keep a file handle after COMMIT. Arbitrary uncooperative analyst sessions are therefore a production availability blocker unless the deployment can enforce session policy or qualifies a hardened extension. The registrar sets the parameter off for its own transactions.

Rollback a serving rollout by stopping triggers, reconciling pending requests, and revoking analytic login membership or interface grants in PostgreSQL. Preserve native workspace, receipts and checkpoints. Keep options separate from standalone YAML so new revisions can omit serving. Removing a mapping deliberately leaves its foreign object, grants and native guard unchanged. A planned decommission must remove dependencies and privileges and audit any manual native contract retirement while holding exclusive ownership. Do not restart a pending request with a new key just to repair serving.

## Synthetic performance and topology

Run `python scripts/benchmark-serving.py` with the disposable fixture environment from `scripts/start-serving-fixture.sh`. It generates an ordered synthetic relation with NULLs, decimal, microsecond timestamps and variable-width UTF-8 text. The scan summary reads the full relation and returns three scalars. Both engines produced equal benchmark results. Each combination had a warm-up per reader and 15 measured queries per reader. DuckDB used two threads per local connection. PostgreSQL used the pinned adapter and transaction-end release. Measurements include client result fetch. The Cloud fixture exposed three logical CPUs on an Intel Xeon Platinum 8573C. Cache and worker contention were left in their normal warm state. No cold-cache, WAN or production SLA is inferred.

| Rows | Workload | Readers | Native p50 / p95 ms | FDW p50 / p95 ms |
| ---: | --- | ---: | ---: | ---: |
| 100,000 | Lookup | 1 | 1.50 / 2.53 | 18.42 / 26.15 |
| 100,000 | Lookup | 4 | 1.68 / 5.47 | 49.95 / 87.96 |
| 100,000 | Scan summary | 1 | 0.97 / 1.31 | 18.44 / 21.74 |
| 100,000 | Scan summary | 4 | 1.40 / 4.31 | 52.10 / 92.12 |
| 100,000 | Grouped | 1 | 1.74 / 2.30 | 81.06 / 88.70 |
| 100,000 | Grouped | 4 | 3.01 / 5.79 | 261.67 / 473.10 |
| 1,000,000 | Lookup | 1 | 1.57 / 2.25 | 20.96 / 24.89 |
| 1,000,000 | Lookup | 4 | 2.17 / 5.63 | 53.70 / 93.29 |
| 1,000,000 | Scan summary | 1 | 2.93 / 5.51 | 24.04 / 35.19 |
| 1,000,000 | Scan summary | 4 | 5.42 / 22.85 | 72.81 / 98.91 |
| 1,000,000 | Grouped | 1 | 6.85 / 8.81 | 640.21 / 1186.75 |
| 1,000,000 | Grouped | 4 | 22.81 / 64.90 | 1847.18 / 2810.86 |

Native process RSS reached 162 MiB, including fixture generation and concurrent readers. The largest FDW backend high-water mark was 185 MiB. Individual PG backend RSS includes shared pages and cannot be summed to estimate physical memory. PostgreSQL backend CPU counters were collected from procfs and native observations report client-thread CPU; the counters have different scope. EXPLAIN confirmed lookup predicate/projection and scan-summary aggregation pushdown. The grouped query transferred sorted bucket and decimal inputs and aggregated in PostgreSQL. The measured data occupied 0.76 MiB and 4.01 MiB in the respective native files. Serving relations had `relkind='f'` and NULL `pg_relation_filenode()`, with no PostgreSQL heap or persistent Gold copy.

Pilot read-mostly lookups and narrow pushed summaries against explicit latency and concurrency budgets. For expensive ad hoc groupings, prefer native DuckDB within the existing batch availability policy. Qualify representative plans, ACLs, type edges, filesystem locking and failover before adoption. Remote/shared-network filesystems, replica and HA topologies, PostgreSQL versions other than 15, other operating systems and architectures, managed PostgreSQL, alternate DuckDB builds, mixed extension runtimes, Quack, and PgBouncer statement pooling are outside the qualified topology.
