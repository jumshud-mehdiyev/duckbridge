# Release and qualification status

DuckBridge v0.3.0 is a prerelease candidate for independent operator acceptance. Install from the application-only archive with hash-pinned upstream dependencies. The full offline dependency bundle remains private. See the [installation and rollback guide](INSTALL_ARCHIVE.md) and [acceptance test](USER_ACCEPTANCE.md).

| Classification | Capability |
| --- | --- |
| Qualified within tested conditions | Python 3.12/Linux amd64, PostgreSQL 15.20 and local DuckDB 2.0.1. Tested full refresh, verified-source change strategies, atomic publication, reconciliation, scheduling and scoped read-only FDW with cooperative readers. |
| Experimental | Native ATTACH and postgres_query with the verified local scanner. The Airflow example has syntax-check evidence. |
| Production gate | Compatible signed scanner deployment, enforceable FDW lock release for arbitrary analyst sessions, representative capacity and recovery. |
| Out of scope | CDC, automatic incremental hard-delete propagation, distributed commit, Quack, Parquet and persistent PostgreSQL Gold copies. |

Controlled cold caches, physical ENOSPC, network filesystems, HA and managed deployments remain unqualified. See the [qualification report](QUALIFICATION.md), [licensing review](LICENSING.md) and [production adoption guide](../PRODUCTION_ADOPTION.md).


Paired ATTACH trials qualified 10M, 30M and 50M physical PostgreSQL facts on standard GitHub Actions runners. Each scale used three trials per implementation and exact PostgreSQL, DuckDB and local FDW comparisons. Admission declined 100M. The physical scale result does not qualify production capacity, availability or recovery. [Paired qualification evidence](../examples/benchmark/large_scale/performance-qualification.md)
