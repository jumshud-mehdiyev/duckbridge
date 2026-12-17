# Release and qualification status

DuckBridge v0.2.0 is a source prerelease. Build the wheel from a reviewed source checkout. See [GitHub Releases](https://github.com/jumshud-mehdiyev/duckbridge/releases) for available tags, the [changelog](../CHANGELOG.md) for release changes, and the [installation guide](INSTALL.md) for migration and rollback.

| Classification | Capability |
| --- | --- |
| Qualified within tested conditions | Python 3.12/Linux amd64, PostgreSQL 15.20 and local DuckDB 2.0.1. Tested full refresh, verified-source change strategies, atomic publication, reconciliation, scheduling and scoped read-only FDW with cooperative readers. |
| Experimental | Native ATTACH and postgres_query with the verified local scanner. The Airflow example has syntax-check evidence. |
| Production gate | Compatible signed scanner deployment, enforceable FDW lock release for arbitrary analyst sessions, representative capacity and recovery. |
| Out of scope | CDC, automatic incremental hard-delete propagation, distributed commit, Quack, Parquet and persistent PostgreSQL Gold copies. |

The 10M trial used a generated PostgreSQL view. The 50M profile, controlled cold caches, physical ENOSPC, network filesystems, HA and managed deployments remain unqualified. See the [qualification report](QUALIFICATION.md), [licensing review](LICENSING.md) and [production adoption guide](../PRODUCTION_ADOPTION.md).

For the v0.2.0 announcement, link the source prerelease and synthetic quickstart once the release is available. Keep deployment claims within the tested profile.

Paired ATTACH trials qualified 10M, 30M and 50M physical PostgreSQL facts on standard GitHub Actions runners. Each scale used three trials per implementation and exact PostgreSQL, DuckDB and local FDW comparisons. Admission declined 100M. The physical scale result does not qualify production capacity, availability or recovery. [Paired qualification evidence](../examples/benchmark/large_scale/performance-qualification.md)
