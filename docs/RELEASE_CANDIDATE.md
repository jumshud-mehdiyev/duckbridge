# Release and qualification status

The available public release is the [v0.1.0 source prerelease](https://github.com/jumshud-mehdiyev/duckbridge/releases/tag/v0.1.0). Main contains additional reliability improvements tracked under **Unreleased**. Build the wheel from a reviewed checkout. See the [changelog](../CHANGELOG.md) and [installation guide](INSTALL.md).

| Classification | Capability |
| --- | --- |
| Qualified within tested conditions | Python 3.12/Linux amd64, PostgreSQL 15.20 and local DuckDB 2.0.1. Tested full refresh, verified-source change strategies, atomic publication, reconciliation, scheduling and scoped read-only FDW with cooperative readers. |
| Experimental | Native ATTACH and postgres_query with the verified local scanner. The Airflow example has syntax-check evidence. |
| Production gate | Compatible signed scanner deployment, enforceable FDW lock release for arbitrary analyst sessions, representative capacity and recovery. |
| Out of scope | CDC, automatic incremental hard-delete propagation, distributed commit, Quack, Parquet and persistent PostgreSQL Gold copies. |

The 10M trial used a generated PostgreSQL view. The 50M profile, controlled cold caches, physical ENOSPC, network filesystems, HA and managed deployments remain unqualified. See the [qualification report](QUALIFICATION.md), [licensing review](LICENSING.md) and [production adoption guide](../PRODUCTION_ADOPTION.md).

For a professional announcement, point to the source prerelease and synthetic quickstart. Describe current main improvements as unreleased and keep deployment claims within the tested profile.
