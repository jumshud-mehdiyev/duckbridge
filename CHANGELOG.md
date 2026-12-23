# Changelog

## 0.3.0 prerelease candidate

- Add an application-only Linux amd64 installer with a checksum, SBOM and hash-pinned upstream wheels.
- Guide discovery, first extraction, source-verified incremental setup and optional scheduling.
- Add dedicated-account setup and staged upgrade, rollback and uninstall. Public redistribution of the full offline wheelhouse remains gated.

See the [release notes](docs/RELEASE_CANDIDATE.md) and [operator acceptance test](docs/USER_ACCEPTANCE.md).

## 0.2.0 source prerelease

- Publish validated full-refresh tables by transactional rename, reusing their DuckDB blocks. Publication still commits data, checkpoints and receipts together.
- Run the native ATTACH exact count in PostgreSQL within the verified extraction snapshot. Preserve private scratch and the sealed writer.
- Qualify 10M, 30M and 50M physical PostgreSQL tiers with exact PostgreSQL, DuckDB and FDW parity. At 50M, median ETL fell from 410.04 s to 250.12 s and median publication from 152.46 s to 12.38 s. Sampled peak spill fell from 20.33 GiB to zero. [Paired results](examples/benchmark/large_scale/performance-qualification.md)

Upgrading from v0.1.1 keeps YAML v1 and native catalog v5 with PostgreSQL migrations 001–004. Pause scheduling, reconcile unfinished requests and back up matched state before installing the new wheel. [Upgrade and rollback instructions](docs/INSTALL.md#upgrade-from-a-pre-release-checkout)

## 0.1.1 source prerelease

- Bind change checkpoints to a logical source UUID. Native catalog v5 preserves older checkpoints and requires an explicit rebuild before they advance.
- Persist native attempt evidence before metadata acknowledges a claim. Add guarded legacy recovery and regressions for interrupted handoffs and serving acknowledgements.
- Reserve scheduler request keys and skip historical collisions without blocking the queue.
- Include the 9999-12-31 sentinel in DATE_BATCH results and preserve half-open intervals wherever the exclusive upper bound is representable.
- Update build and test pins and combine coverage across parent and child processes.
- Document deployment fit, trust boundaries and governance. Add a reproducible source installation, Python runtime SBOM, and CI coverage of the README quickstart.

Before upgrading, pause scheduling and back up the workspace and metadata. Catalog v5 preserves existing v0.1.0 checkpoints. Checkpoints without a verified source identity require a controlled rebuild before change extraction resumes. See the [upgrade instructions](docs/INSTALL.md#upgrade-from-a-pre-release-checkout).

## 0.1.0 source prerelease

- Added a Python 3.12 wheel and CLI for YAML validation, planning, initialization, execution and run history.
- Added native DuckDB Raw, Silver and Gold publication, typed PostgreSQL extraction, blocking quality checks, and atomic checkpoint and receipt updates.
- Added versioned PostgreSQL metadata, pipeline and revision selection, idempotent execution requests, and reconciliation of ambiguous and partial outcomes.
- Added incremental and static/mutable extraction with psycopg, and a restricted DATE_BATCH projection strategy.
- Added one-shot scheduling, external dependency events, bounded retries, logs, and optional scheduler examples.
- Added opt-in native PostgreSQL extraction and read-only PostgreSQL foreign tables over approved Gold datasets.
- Hardened compatibility batch inserts, extension artifact staging, queue buffering, resource diagnostics and quality result bounds.
- Added synthetic 1M and 10M scale qualification, failure drills, installed-wheel verification, and independent Gold-serving CI.

See the [candidate decision and limitations](docs/RELEASE_CANDIDATE.md) and [upgrade instructions](docs/INSTALL.md).
