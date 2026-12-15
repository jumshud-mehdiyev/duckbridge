# DuckBridge architecture

DuckBridge moves recurring analytical work from PostgreSQL into a local DuckDB workspace. A metadata compiler plans a dependency graph. A Python runner extracts bounded snapshots, transforms them with SQL, validates candidate outputs, and advances the workspace revision and source checkpoints together. The primary deployment runs scheduled batch ETL during an off-hours window when analytical readers are normally inactive. Raw, Silver and Gold are native tables in the same DuckDB file.

~~~mermaid
flowchart LR
    A[PostgreSQL source A] --> E[Read-only extraction]
    B[PostgreSQL source B] --> E
    M[Versioned YAML and SQL] --> P[Validator and DAG planner]
    O[CLI or scheduler] --> P
    P --> E
    subgraph W[Single writer DuckDB workspace]
        R[Raw] --> S[Silver]
        S --> G[Gold]
        Q[Quality gates] --> C[Publish transaction]
        G --> C
        C --> T[Revisions, watermarks and audit]
    end
    E --> R
    C --> D[Native readers outside the ETL window]
    D -. Optional read-only access .-> F[Optional PostgreSQL serving]
~~~

## Proposed repository layout

~~~text
AGENTS.md
docs/                  Architecture, requirements, roadmap, tests, security, decisions
pyproject.toml         Python 3.12 package, CLI and optional extras
src/duckbridge/         config, planner, runner, extract, storage, quality, cli
src/duckbridge/migrations/  Versioned DuckDB catalog migrations
examples/synthetic/    YAML, SQL, seeds and a walk-through
tests/unit/            Configuration, planning and retry tests
tests/integration/     PostgreSQL and DuckDB end-to-end tests
tests/optional/        Airflow and serving adapter tests
compose.yaml           Local synthetic PostgreSQL and runner profiles
.github/workflows/     PR verification and release builds
~~~

## Metadata model

| Entity | Fields and invariants |
| --- | --- |
| Workspace | Config schema version, name, file path, memory/threads/spill limits, run timeout and source concurrency limits. Own one lock and catalog per workspace. |
| Source connection | Stable ID, secret reference, approved endpoint, time zone, transaction and statement timeout, parallel-read limit. |
| Source table | Stable ID and connection ID, schema and relation, explicit projection, expected types and nullability, key columns, refresh mode, cursor column, overlap and delete policy. IDs distinguish equal names across sources. |
| Dataset | Stable ID, layer, target relation, upstream IDs, SQL path, column mappings, key and output schema, rules and contract version. Restrict references to declared dependencies. |
| Rule | Stable ID, target, type, threshold, severity, trusted SQL path if applicable. Quantity checks distinguish legitimate empty output from missing input. |
| Run and attempt | Run ID, attempt number, trigger, timestamps, configuration and SQL digests, engine versions, status and sanitized diagnostic code. Record node statistics and attempts. |
| Input batch and watermark | Table ID, lower/upper bounds, snapshot metadata, source/extracted counts, checkpoint before and after. Store cursor as typed values and track refresh generation. |
| Dataset revision and validation | Revision ID, producer attempt, ordered upstream revision IDs, schema fingerprint, row counts and rule results. Record the published run and input lineage in the catalog. |

Use strict YAML parsing and typed validation. Reject unknown fields, duplicate IDs or keys, ambiguous mappings, out-of-root SQL paths, incompatible layers and dependency cycles. Column mappings name the source and target, type coercion and null behavior. Use deterministic topological sorting with stable ties and compute the downstream closure for a changed source and upstream prerequisites for a targeted run.

### Implemented PostgreSQL control plane

One PostgreSQL schema stores source and dataset revisions, named pipelines, ordered steps, serving mappings, and execution state for one local workspace. YAML import and PostgreSQL execution share the config compiler and dependency planner. An execution pins its revision, including SQL assets. Native DuckDB remains authoritative for publication. It writes an append-only receipt atomically with table replacements. A PostgreSQL session claim and the local writer lock guard reconciliation. A durable receipt can settle an interrupted acknowledgment after the current publication markers have advanced. See the [metadata schema and workflow](METADATA.md).

## Extraction and layers

- Use psycopg 3 with named cursors and bounded fetch batches. Use read-only PostgreSQL REPEATABLE READ transactions per source table or configured source group. Read bounds and extract within the same snapshot. Default to one active read per physical source endpoint and one extraction worker. Bound connection acquisition, connect, statement, idle-in-transaction and elapsed extraction times. Aliases share a connection budget. Deployments with several workspaces must allocate their limits so the sum fits the database budget. Apply session timeouts, explicit projections, indexed predicates and per-source limits. Separate databases have independent snapshots.
- Full refresh scans the selected relation into run-scoped staging. Incremental mode captures an upper source-clock cutoff with a safety lag and scans the half-open interval from the previous cutoff minus the replay overlap to the new cutoff. Order by cursor and stable key for bounded reads. A regressing cutoff is a source-health failure. Null cursors and invalid keys fail validation. Use UTC and preserve native timestamp precision.
- The cursor must update on every relevant change. Configure overlap and safety lag to cover commit delay and clock skew. Late commits or backdated updates beyond the replay band can be missed. Periodic reconciliation detects drift. For a given key, the current source snapshot row is authoritative within the window. Enforce unique source keys and deduplicate retry batches by their staging identity. Model tombstones as keyed rows with cursor and deletion flag. Apply deletion to current Raw/Silver/Gold state in the same workspace commit as checkpoint advancement. Preserve deletion markers through the replay window. A source that hard-deletes rows requires a complete authoritative refresh or a qualified change feed. Never infer deletes from absence in an incremental batch.
- Raw preserves source names/types where supported and carries provenance. A keyed incremental merge updates a current raw relation. Silver standardizes names, types, keys and business rules. Gold exposes tested analytical contracts. Start with deterministic Silver and Gold rebuilds, then add incremental transformations after correctness and workload evidence.
- Treat source counts as opt-in promotion checks on large sources. Count extracted rows while streaming and reconcile against staging, rejected rows, and publish totals. Use targeted exact counts or tolerances when configured. For different source snapshots, record each extraction time and allow freshness/skew quality rules.

### Implemented advanced strategies

Psycopg change extractors stage a bounded source snapshot and apply key-based changes to the native Raw table inside the publication transaction. Incremental cutoffs and static promotion boundaries stay in the same DuckDB commit as downstream tables and receipts. DATE_BATCH adds a validated row-local projection over one dependency and records half-open batch progress with publication. See the [strategy contracts and recovery workflow](STRATEGIES.md).

### Native extraction qualification

YAML v1 models engine, load type and strategy independently. `FULL_REFRESH` with `STANDARD` supports the existing psycopg extractor, native read-only ATTACH plus CTAS, and reviewed explicit `postgres_query` SELECTs. Native paths are explicit opt-ins. The PostgreSQL extension must match DuckDB 2.0.1 and pass the configured digest check. Signed distribution is still an open deployment gate. Test builds use the pinned upstream extension in an isolated worker with unsigned loading allowed specifically for the verified local artifact.

The writer acquires the usual lock first and prepares native Raw candidates in a subprocess before running configured transformation and quality SQL. The worker loads the extension, attaches with PostgreSQL read-only REPEATABLE READ, and closes after writing a native scratch database. The writer imports using generated SQL, detaches the scratch catalog, and disables external access and locks configuration before evaluating configured SQL. No PostgreSQL extension or source catalog is loaded into the transformation connection. All final tables and successful run metadata use the original single DuckDB publication transaction.

EXACT uses a single native source connection, disables CTID parallel scanning, checks the remote read-only REPEATABLE READ state, and executes count and scan in one explicit transaction. An integration probe inserts a source row while the count is blocked and verifies the later scan still observes the count snapshot. NONE omits the independent count and still reconciles native worker rows against imported staging rows. A subprocess deadline, PostgreSQL connection/statement/idle timeouts, and client-disconnect checks bound native failures. Ordinary cancellation or failure removes scratch files. A hard process kill can leave scratch files for operator cleanup; DuckDB publication recovery remains independent of them. Memory and spill limits are per engine connection and do not cap aggregate process RSS or the size of native candidate files.

## Execution and publication

~~~mermaid
stateDiagram-v2
    [*] --> Planned
    Planned --> Locked
    Locked --> Extracting
    Extracting --> Transforming
    Transforming --> Validating
    Validating --> Publishing
    Publishing --> Committed
    Extracting --> Failed
    Transforming --> Failed
    Validating --> Failed
    Publishing --> Recovering
    Recovering --> Committed
    Recovering --> Failed
    Failed --> Planned: retryable and within budget
    Committed --> [*]
~~~

1. Acquire the exclusive non-blocking workspace lock before migrations, recovery, writable catalog opens or checkpoint reads. All writer entry points use the same canonical workspace path and stable OS lock inode. Hold the lock for the entire run, including failure bookkeeping. A process exit releases the OS lock. Never remove a lock file to clear contention. Resolve and validate metadata before extracting. Deduplicate scheduler triggers through a stable invocation key. Schedule sequential writes, with bounded extraction across sources after baseline testing.
2. Record the attempt and build isolated staging. Read from committed upstream revisions or the current attempt's staged candidates. Persist rule results, metrics and failure summaries without storing rejected row payloads in operational logs.
3. In a single DuckDB transaction publish all selected datasets and update checkpoints, published run metadata and the success marker. Apply transactional writes to native tables at stable names. Keep run-scoped staging separate from published tables. Test DDL and reader behavior on the pinned version. For subset runs, defer extraction/checkpoint changes unless the affected downstream closure is included. Clean staging after completion or under lock at startup.
4. Use bounded exponential backoff with jitter for transient connection errors. Retry the attempt with a fresh source snapshot unless a durable verified batch is reusable. Retry by re-resolving the durable success marker after an ambiguous commit. Require an explicit administrative replay to change published generations. Replay and backfill may rebuild data but must never silently rewind a live checkpoint.

| Scenario | Expected handling |
| --- | --- |
| Source timeout or dropped connection | Discard incomplete batch. Retry within budget. Preserve published state and checkpoints. |
| Schema drift, bad type, failed rules | Fail closed, preserve current revision, capture rule ID and counts. Resume after mapping, rule or source contract correction. |
| Process dies between extraction and commit | OS releases the lock. Catalog keeps the committed revision. On startup mark abandoned attempts and reclaim their staging after checking ownership. |
| Commit response lost | Reopen the catalog and look up the durable attempt and revision before retrying. |
| Overlapping scheduler or manual run | Second writer gets a documented busy exit code. Airflow pools and task limits reduce avoidable contention. |
| Out of memory or disk | Stop publication, preserve prior state, surface resource diagnostics and clean abandoned staging under lock. |
| Corrupt or missing workspace | Restore a consistent catalog and data backup together. Verify restored data, checkpoints and the last successful run before resuming. |

## Operations and deployment

Default to a single host with local durable storage. Use an OS advisory lock for compliant writers and use DuckDB file locks to detect other processes. Schedule read-only access when the writer is closed. Keep live DuckDB files off shared filesystems where locking and durability semantics are unqualified. Start with a configurable DuckDB memory limit below the container cap, small fetch batches, explicit threads and a dedicated quota-bound spill volume. Measure RSS because the engine limit does not bound every allocation. Bound statement, lock and whole-run timeouts. Emit structured logs and duration, counts, bytes, lag, retry and validation metrics with run and dataset IDs. Never log DSNs or row values.

Use Docker Compose with one or two isolated synthetic PostgreSQL instances for development. Cron or a system timer can launch the CLI on a small VM or existing machine with persistent workspace and backups. Keep one owner for each workspace when Airflow invokes the CLI through a dedicated worker or service. Independent workspaces may run in parallel within host budgets. Use the scheduler for retry timing and overlap control and retain lock and idempotency checks in DuckBridge. Drop external integrations from minimal deployments.

The standalone CLI provides `config validate`, `plan`, `init`, `run` and `history`. Metadata initialization applies control-plane migrations. Metadata execution and reconciliation use stable request keys and return structured outcomes. See [metadata](METADATA.md) for exit codes. Back up after quiescing the writer or through an engine-supported consistent backup process. Test restore against the catalog and WAL behavior of the pinned version. See [serving decisions](DECISIONS.md) for the PostgreSQL access boundary.

## Reader and writer coordination

Use a single local runner and a single DuckDB catalog. Open the file for writing after acquiring the workspace lock and before contacting any source. A second pipeline invocation returns busy. When an unexpected analytical reader holds a DuckDB file lock, retry the open with bounded backoff within the run deadline. Exit busy if the file remains locked. Never terminate an analytical session or change published data or checkpoints because of a lock conflict. Log the workspace, lock category, elapsed wait and retry count without credentials. Close all DuckDB handles before releasing writer ownership.

Run separate analytical processes in read-only mode while ETL is idle. Multiple read-only processes may coexist subject to the pinned engine and adapter behavior. Native Gold is read at stable table names after the writer closes. Optional PostgreSQL serving connects to the same native file using a separately installed, pinned FDW. Metadata applies catalog effects after native publication and reconciles partial results. The runner enforces native schema guards without connecting to the serving database. See [Gold serving](SERVING.md). DuckDB owns the data and checkpoint transaction. Source PostgreSQL snapshots are read-only and independent.

## Evolution and operational contracts

- Version configuration independently from catalog migrations and dataset output schemas. Reject unknown newer versions. Apply tested ordered migrations under the writer lock and back up before migration. Store configuration and SQL digests with the revision.
- Compare source projections and types against declared contracts before extraction. Unreferenced additive source columns are harmless. Dropped or renamed projected fields and incompatible types stop execution. Output changes require contract review. For breaking Gold changes publish a new versioned interface, migrate downstream consumers and retain the previous contract through cutover.
- Validate exact dependency IDs, cycles, layer direction, duplicate physical targets and contract versions. At runtime bind each dependency to a committed or current staged revision. SQL references must match those declarations through controlled relation bindings and review.
- Reserve memory headroom for Python, drivers and DuckDB allocations outside its memory limit. Enforce a process or container RSS ceiling where available. Configure fetch sizes, thread limits, spill path and maximum spill bytes. Bound input batch bytes as well as row counts. Throttle or abort before staging exhausts disk and verify cleanup after crashes.
- Emit structured run, attempt, source and revision IDs plus extraction rows/bytes, query and snapshot age, validation outcome, committed cutoff and data freshness. Monitor busy exits, late-watermark drift, retries and remaining disk space. Record rejection counts without row payloads. Blocking rules preserve the prior revision and checkpoint. Warnings are retained with the successful revision.
