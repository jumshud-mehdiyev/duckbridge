# Changelog

## Unreleased

- Bind change checkpoints to a logical source UUID. Native catalog v5 preserves older checkpoints and requires an explicit rebuild before they advance.
- Persist native attempt evidence before metadata acknowledges a claim. Add guarded legacy recovery and regressions for interrupted handoffs and serving acknowledgements.
- Reserve scheduler request keys and skip historical collisions without blocking the queue.
- Preserve half-open DATE_BATCH intervals for the 9999-12-31 sentinel.
- Update build and test pins and combine coverage across parent and child processes.
- Document deployment fit, trust boundaries, governance, and the source-prerelease installation path.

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
