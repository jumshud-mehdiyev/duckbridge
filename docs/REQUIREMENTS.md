# Requirements

This is the design and acceptance backlog. Items in the acceptance column include future qualification work. See the [implementation status](RELEASE_CANDIDATE.md) and [test evidence](TESTING_STRATEGY.md).

| ID | Requirement | Acceptance evidence |
| --- | --- | --- |
| R1 | Python 3.12, PostgreSQL 15+, pinned DuckDB. Versioned metadata describes many named PostgreSQL connections, schemas and tables. | Load two source databases with repeated table names in distinct schemas and verify separate identities. |
| R2 | Full refresh, incremental extraction and durable per-source-table watermarks. | Backfill and restart across equal cursor values, failed commits and replay windows. Validate and document source cursor guarantees. |
| R3 | Raw, Silver and Gold. Apply typed column mappings and versioned SQL. Order dependencies automatically. | Execute a diamond DAG exactly once per node, and reject missing references, cycles and incompatible mappings before extraction. |
| R4 | Validate quantity and quality before publication. | Enforce complete batch accounting, row-count tolerance, key uniqueness, nullability and configurable SQL assertions. Retain metrics and authorized warning/failure outcomes. |
| R5 | Atomic workspace publication, repeatable execution and restart recovery. | Inject failures before and after the local commit. Verify complete outputs, matching checkpoints and correct detection of an already committed attempt. |
| R6 | History, audit, configurable resources and concurrency. | Trace attempts, inputs, output revisions, timings and rule results. Prove overlap prevention, bounded extraction, and safe spill handling. |
| R7 | Administrative and execution CLI, scheduler-compatible operations and optional Airflow. | Validate config, plan, initialize/migrate, run, inspect history and replay via CLI. Exercise overlap and exit behavior in an isolated scheduler profile. |
| R8 | Native DuckDB tables for Raw, Silver and Gold. Investigate optional direct PostgreSQL read access to native Gold without a second persistent copy. | Qualify an adapter in isolation for file-lock handoff, scoped roles, type fidelity, stable memory and acceptable latency. The native core is usable independently of qualification. |
| R9 | Docker local development, unit and integration coverage, GitHub Actions, and contributor/operator documentation. | Build and install a wheel, run synthetic suites, and reproduce local setup from documentation. |
| R10 | Synthetic-only project data, least privilege, secret hygiene and optional external integrations. | Prove scoped roles, sanitized output, restricted networking and absence of plaintext secrets in fixtures and logs. |

Incremental mode requires a declared source contract. The first release supports stable upsert keys and timestamp-based increments with a bounded lateness window. Hard deletes require a full refresh in the current implementation. Tombstone application remains a future acceptance criterion. CDC and arbitrary cross-source snapshot consistency are outside the first release. Production readiness requires documented capacity limits, recovery drills, and supported-version evidence.

| Additional ID | Requirement | Acceptance evidence |
| --- | --- | --- |
| R11 | Single writer and off-hours read/write handoff | Race two writer processes. Hold a read-only connection and verify bounded busy exit with the reader intact. Close it and confirm successful publication and subsequent read-only access. |
| R12 | Schema evolution and metadata compatibility | Accept an unreferenced source addition. Reject a removed mapped column and unknown metadata version before source scans. Verify reversible cutover to a new Gold contract. |
| R13 | Protect OLTP and bound resource use | Verify per-endpoint connection limits across aliases, indexed incremental predicates, elapsed/row/byte budgets, bounded RSS and spill, and preservation of current revisions after budget failures. |
| R14 | Explicit delete and late-data semantics | Test tombstone replay, hard-delete reconciliation on full refresh, and detection of beyond-window discrepancies. |
| R15 | Independent optional integrations and traceable recovery | Install the core wheel without Docker, Airflow, extension binaries or cloud tooling. Run from the CLI and reconstruct the last committed run and checkpoint from audit records. |
