# Testing strategy

All checked-in fixtures use synthetic data and isolated PostgreSQL databases. Start with [contributor setup](../CONTRIBUTING.md#run-checks).

| Profile | Current evidence |
| --- | --- |
| Unit and core PostgreSQL | CI runs typed configuration, quality, snapshots, atomic rollback, scheduling and workspace recovery tests. |
| Native scanning | CI builds the pinned local scanner, runs the integration suite, and executes the installed wheel. A signed production profile has not been qualified. |
| Gold serving | A separate CI job builds the pinned FDW and runs the serving integration profile. Linux tests cover direct and PgBouncer session and transaction pooling. |
| Process failure | Tests terminate children at the native/metadata handoff and after serving acknowledgement, then assert queue recovery and receipt preservation. |
| Legacy migration | Tests check catalog v4 checkpoint preservation and fail-closed advancement after v5 upgrade. The Phase 1 drill bootstrapped with v0.1.0 source before migration. |
| Airflow | Syntax-checked example. Runtime scheduler qualification remains open. |

The core CI profile combines branch coverage across parent and instrumented child processes. SIGKILLed processes cannot flush their own coverage. Test assertions verify the observable recovery outcome. Without optional fixtures, report skipped tests rather than describing them as exercised.

See [qualification measurements](QUALIFICATION.md) for scale, resource and failure evidence. Qualification for a production deployment additionally needs representative data and network conditions, physical storage failures and recovery, and the actual extension, pooling and filesystem configuration. Hard-delete propagation through incremental tombstones is out of scope.
