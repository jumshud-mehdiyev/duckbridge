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

## Final installation-branch benchmark

The completed campaign tested PR #11 head `364cbd3`, subsequently merged as the base of this release preparation. The v0.3.0 release changes do not change the ETL engine. Each pair used the same physical PostgreSQL heap, four DuckDB threads and 8 GiB configured DuckDB memory on a standard Ubuntu runner. Each implementation ran three times per scale. All 18 trials passed exact PostgreSQL, DuckDB and FDW comparisons. No trial failed.

| Physical facts | Paired median ETL, baseline → PR (s) | Median publication (s) | Peak process RSS (GiB) | Peak sampled cgroup memory (GiB) | Peak sampled spill (GiB) | Published DB (GiB) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 10M | 50.560 → 49.003 | 15.593 → 5.544 | 6.518 → 3.987 | 9.625 → 8.120 | 0 → 0 | 1.905 → 1.924 |
| 30M | 218.920 → 147.987 | 80.170 → 9.309 | 8.296 → 8.407 | 14.550 → 13.652 | 7.894 → 0 | 5.706 → 5.765 |
| 50M | 324.247 → 194.256 | 118.125 → 11.025 | 8.473 → 8.444 | 14.387 → 14.341 | 20.897 → 0 | 9.506 → 9.602 |

Compared across runs with the published v0.2.0 medians (43.17, 117.12 and 250.12 s), the PR medians were 13.5% slower at 10M, 26.4% slower at 30M and 22.3% faster at 50M. The old-code comparator also shifted in the same direction at every scale across the campaigns. These are meaningful cross-run differences with uncontrolled runner and cache conditions. Within the new campaign the PR was faster at every scale, with small increases in published database size and in peak process RSS at 30M. The pair does not isolate the installation changes from the earlier publication optimization.

[Campaign and raw JSONL artifacts](https://github.com/jumshud-mehdiyev/duckbridge/actions/runs/50244228264)
