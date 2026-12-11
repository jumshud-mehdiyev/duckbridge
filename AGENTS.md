# DuckBridge contributor instructions

DuckBridge is an independent, reusable PostgreSQL-to-DuckDB analytics framework. Use Python 3.12, PostgreSQL 15 or newer, and a pinned DuckDB version. Treat the architecture and roadmap as proposals until their acceptance gates pass.

- Use synthetic fixtures and isolated databases. Never connect to corporate infrastructure or external production databases, import proprietary code or schemas, or commit credentials.
- Keep Docker, Airflow, PostgreSQL extensions and cloud providers outside the core Python runtime. Use native DuckDB tables for Raw, Silver and Gold. Keep optional PostgreSQL serving outside the runner and require isolated runtime qualification before claiming support. Keep optional features independently installable and testable.
- Validate metadata, SQL inputs, and dependency graphs before execution. Quote identifiers and bind values. Treat transformation SQL as trusted repository code and run it with restricted engine capabilities.
- Preserve one-writer ownership, atomic publication, checkpoint consistency and idempotent restart when changing pipeline behavior.
- For a behavior change, run the affected unit and integration suites and document skipped profiles and their reasons. Keep schema changes versioned and include recovery implications.
- Design for off-hours batch runs. Handle busy files with bounded retries and leave analytical sessions running.
- Use a topic branch and review changes through a pull request. Keep main protected. Provisioning paid infrastructure is outside this project plan.

See the [architecture](docs/ARCHITECTURE.md), [requirements](docs/REQUIREMENTS.md), [roadmap](docs/ROADMAP.md), [testing strategy](docs/TESTING_STRATEGY.md), [security design](docs/SECURITY.md), and [decisions](docs/DECISIONS.md).
