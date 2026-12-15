# v0.1.0 release candidate

The candidate is for owner review and isolated evaluation. The local `duckbridge-etl` wheel uses version 0.1.0. Public distribution, release tags and repository visibility remain separate decisions.

| Classification | Capability |
| --- | --- |
| Qualified within tested conditions | Linux amd64/Python 3.12 with PostgreSQL 15.20 and local DuckDB 2.0.1. YAML and metadata full refresh, checkpointed psycopg strategies, validated SQL, atomic publication, one-shot orchestration and receipt reconciliation. Local read-only Gold serving with the pinned FDW and cooperative readers. |
| Experimental | Native ATTACH and postgres_query with the reviewed local artifact. Airflow example at syntax-check scope. Workload-specific optimizations beyond the measured profiles. |
| Blocked | Public publication pending ownership, history privacy and release approval. Signed native extension deployment. Enforceable transaction-end release for arbitrary analyst sessions with stock duckdb_fdw. |
| Out of scope | CDC, automatic hard-delete propagation, distributed commit, Quack, Parquet and persistent PostgreSQL Gold copies. |

The 10M trial used a generated PostgreSQL view. The 50M run, controlled cold caches, physical ENOSPC, network filesystems, HA and managed deployments remain unqualified. Review the [qualification report](QUALIFICATION.md) and [compatibility matrix](INSTALL.md) before adopting the candidate.

## Owner decisions

**GO for owner review and isolated evaluation. NO-GO for public release until ownership, history privacy and publication are approved.**

- **License and package review.** The proposed Apache-2.0 source license and the new distribution name are part of the release configuration. Review the [ownership and redistribution gates](LICENSING.md) before approving publication.
- **History privacy.** Review author and committer identity metadata before changing repository visibility. The release audit found a non-noreply identity in historical Git headers. Its value is deliberately omitted from release materials.
- **Production use.** Rehearse restore, review trusted SQL and secret scope, benchmark the actual data, and enforce read/write windows. The stock FDW exposes retention as USERSET. Parameter revocation and role defaults do not prevent a direct analyst override.
