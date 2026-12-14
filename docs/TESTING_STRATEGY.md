# Testing strategy

## Checkout and Cloud evidence

The inspected checkout is `/workspace/duckbridge`, on branch `work` at `51b3067` before documentation changes. It had a README, a Python-oriented ignore file and no application code, test suite, Compose file or GitHub Actions workflow. The selected Linux amd64 environment has Python 3.12.14, a working rootless Docker 29.9.2 daemon and Compose 2.40.3. The cgroup reports 2 CPUs of quota and 8 GiB of memory. PostgreSQL server/client binaries and Airflow were absent from the host PATH. The existing repository virtual environment has DuckDB 2.0.1 and psycopg 3.3.10. Pytest 9.2.0 installed in a disposable environment. Synthetic DuckDB probes passed for rollback and native-file lock rejection from a second process while a writer held the file.

An official PostgreSQL 15 image pulled successfully. PostgreSQL 15.20 started in a disposable container with networking disabled and answered a version query over its local Unix socket. The probe verified image availability, container startup and SQL execution. Multi-instance networking and host-to-container driver access remain to be exercised by the first integration suite.

## Execution matrix

| Profile | Current Codex Cloud | GitHub Actions or dedicated environment |
| --- | --- | --- |
| Metadata, planner, mapping, retries, CLI and DuckDB SQL | Suitable with Python and disposable dependencies. There is no DuckBridge suite yet. | Required on each PR, plus distribution build and installed-wheel smoke tests. |
| PostgreSQL extraction, independent source DBs, cursor edge cases, privileges and rollback | Suitable for isolated rootless Docker PostgreSQL once the required images are available. No host services required. | Run PostgreSQL 15 and latest supported major on PRs. Expand majors and reusable migration fixtures on schedule. |
| Crash, lock contention, spill and restore | Suitable for small subprocess and filesystem tests with disposable state. | Run repeatable crash-point and recovery tests in CI. Run larger workloads and failure drills on a dedicated Linux host with explicit resource and storage budgets. |
| Airflow | Container/venv smoke is feasible in principle. Package constraints, scheduler behavior and resources still require a dedicated profile. | Pin a Python 3.12-compatible Airflow release and matching constraints. Test CLI invocation, retry and overlap on an isolated Compose or CI job. |
| PostgreSQL Gold serving | The opt-in profile exercises PostgreSQL 15 with the pinned FDW 2.0.2 and libduckdb 2.0.1 against the live native workspace. See [Gold serving](SERVING.md). | Qualify each supported adapter and major using a separate pinned image and fresh synthetic data. Managed-provider support and additional OS/architecture combinations require their own authorized isolated environments. |

## Test cases and CI

- Unit tests cover metadata schema versions, identifier and mapping behavior, topological ordering, dependency closure, quality rule outcomes, typed bound calculation, retry classification, state transitions and CLI exit codes. Use fixed clocks and seeded fixtures.
- Integration tests exercise a full refresh, independent source routing, end-to-end SQL output, no-op rerun, equal timestamps and multiple keys, in-window late commits, invalid cursors, tombstones, source DDL drift, boundary precision and timezone conversion. Reconcile source, extracted and published counts.
- Inject failures after extraction, after validation, inside the publish transaction and after commit but before success acknowledgment. Verify data and checkpoints against the last committed run and assert repeatability after process death. Test that lock contention cannot create two writers. Detect old checkpoints paired with new data and vice versa.
- Exercise least-privilege roles and redaction using canary secrets. Verify bounded memory and spill behavior using controlled inputs. Run a restore drill into a fresh workspace and compare row counts, schema fingerprints and checkpoints.
- For optional serving, test typed projection from psql, role and path restrictions, bidirectional lock handoff, behavior of idle sessions, read-only access to Gold, query pushdown, latency, peak RSS and absence of a persistent Gold copy. Verify with representative high-cardinality synthetic data.
- In GitHub Actions gate PRs on lint, types, unit tests, PostgreSQL/DuckDB end-to-end tests and package smoke. Pin actions, wheel dependencies and release images. Run expanded version and resource matrices on schedule. Build release artifacts from reviewed tags, verify them in a clean environment and publish only through an authorized release workflow. Collect sanitized test and coverage artifacts and mark skipped optional profiles explicitly.

## Architecture review verification

Documentation review checks apply to the complete seven-file change set. Check links, Mermaid syntax, requirement IDs, Markdown table structure, and whitespace against `origin/main`. Confirm scope is native-only and that reader handoff, publication and recovery rules agree across the documents. Scan the entire diff for likely secrets, private endpoints and production or company-specific references, then inspect the matches in context.

Beyond the existing synthetic Cloud probes, the acceptance suites remain prospective. Add cases for a busy native file, a retained reader session, crash before commit and lost acknowledgment after commit. Assert no automatic reader termination and no checkpoint change on a busy exit. Measure two-source socket usage across endpoint aliases, snapshot age, extracted bytes, peak RSS and spill bytes. Re-run on the supported image and filesystem before making capacity or durability claims.
