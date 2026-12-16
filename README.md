# DuckBridge

[![CI](https://github.com/jumshud-mehdiyev/duckbridge/actions/workflows/verify.yml/badge.svg?branch=main)](https://github.com/jumshud-mehdiyev/duckbridge/actions/workflows/verify.yml)
[![Apache-2.0 license](https://img.shields.io/badge/license-Apache--2.0-blue)](LICENSE)
[![Python 3.12](https://img.shields.io/badge/python-3.12-blue)](docs/INSTALL.md)
[![v0.1.0 source prerelease](https://img.shields.io/badge/release-v0.1.0%20prerelease-orange)](https://github.com/jumshud-mehdiyev/duckbridge/releases/tag/v0.1.0)

DuckBridge is a Python CLI for teams that need recurring analytics from PostgreSQL without running a separate warehouse for every workload. It extracts selected operational data into one native DuckDB file, applies versioned SQL and quality checks, and publishes a consistent set of analytical tables. Analysts can use the last successful publication when a batch fails.

## Where it fits

DuckBridge suits small data and platform teams that run internal reporting, scheduled extracts, or isolated analytical workloads from one or more PostgreSQL sources. It assumes a Linux host, local durable storage, one writer, and planned read/write windows. For continuous CDC, many distributed writers, a highly concurrent multi-tenant serving tier, or centrally managed warehouse capabilities, choose a system designed for those requirements.

| Tool | Role alongside DuckBridge |
| --- | --- |
| DuckDB | Executes local analytics and stores the tables. DuckBridge adds source selection, repeatable runs, validation, and publication. |
| dbt | Provides a broader SQL transformation workflow. Use DuckBridge when the requirement is a bounded PostgreSQL-to-DuckDB batch with a small SQL DAG. It does not execute dbt projects. |
| Airbyte | Provides connector-based ingestion across many systems. DuckBridge focuses on PostgreSQL extraction and a single native workspace. |
| Airflow | Orchestrates dependencies across systems. It can submit work to DuckBridge. A one-shot worker also runs from cron or systemd. |
| Traditional warehouses | Provide managed storage, compute, shared access and governance at wider scope. DuckBridge targets local, scheduled workloads with fewer infrastructure requirements. |

## Processing and publication

```mermaid
flowchart LR
    PG["Required source: PostgreSQL"] -->|"Copy selected rows"| R["Raw"]
    subgraph D["Required: one local DuckDB workspace"]
        R --> S["Silver: typed and cleaned"]
        S --> G["Gold: analytical tables"]
    end
    Y["Required: YAML for standalone or import"] --> C["DuckBridge CLI"]
    M["Optional: PostgreSQL metadata and worker"] -.-> C
    C -->|"Validate and atomically publish"| D
    G --> A["Direct DuckDB readers"]
    G -.->|"Optional FDW reads the native file"| F["PostgreSQL Gold clients"]
```

- **Raw extraction is a physical copy.** PostgreSQL rows are written into DuckDB. Optional **Gold serving is no-copy** in the sense that it avoids a second persistent PostgreSQL heap copy. Queries still read and transfer results through the FDW.
- Standard full refresh uses bounded psycopg streaming. Reviewed native ATTACH and `postgres_query` are opt-in. Checkpointed incremental and static/mutable scans use a verified logical source identity. DATE_BATCH is available for supported single-input projections.
- Dependency validation, exact source count when configured, and blocking row-count, nullability, uniqueness and SQL rules protect publication. DuckDB commits the tables, checkpoints and receipts together.
- Optional PostgreSQL metadata pins revisions and tracks requests, attempts and dependency events. Recovery checks the native receipt before retrying unfinished metadata or serving effects.

[Architecture diagrams](docs/ARCHITECTURE.md) · [Strategy details](docs/STRATEGIES.md) · [Metadata and recovery](docs/METADATA.md) · [Governance](docs/GOVERNANCE.md) · [Security controls](docs/SECURITY.md)

## Synthetic quickstart

Use a clean checkout, Bash, Python 3.12, and Docker with Compose v2. Docker is used for the synthetic source. Run these commands from the checkout root. The distribution is named `duckbridge-etl`. The Python import is `duckbridge`, and the CLI commands are `duckbridge` and `duckbridge-worker`. Install the local wheel while public publication is pending.

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install build==1.3.0
python -m build --wheel
python -m pip install ./dist/duckbridge_etl-0.1.0-py3-none-any.whl
python -m pip check

source examples/synthetic/local-env.sh
duckbridge --config examples/synthetic/config.yaml config validate
duckbridge --config examples/synthetic/config.yaml plan
duckbridge --config examples/synthetic/config.yaml run
duckbridge --config examples/synthetic/config.yaml history --limit 1

python - <<'PY'
import duckdb

with duckdb.connect("examples/synthetic/state/analytics.duckdb", read_only=True) as db:
    for relation, expected in {
        "raw.customers": 12, "raw.products": 8, "raw.orders": 36,
        "raw.order_items": 108, "silver.order_items": 108, "gold.customer_sales": 12,
    }.items():
        assert db.execute(f"SELECT count(*) FROM {relation}").fetchone() == (expected,)
        print(relation, expected)
PY
```

Run `docker compose down -v` in the same shell to remove the disposable synthetic database. The DuckDB file and history remain under `examples/synthetic/state/`. See the [installation and upgrade guide](docs/INSTALL.md) for the tested version matrix and restore procedure.

## Practical examples

- Use the [synthetic YAML and SQL](examples/synthetic/config.yaml) for a six-dataset order pipeline. It builds grouped customer sales from customers, products, orders and order items.
- Import and activate a [metadata revision](docs/METADATA.md), then use the [scheduler examples](docs/SCHEDULING.md) for bounded retries and upstream completion events.
- Use the [serving example](docs/SERVING.md) to register approved Gold tables in PostgreSQL. The local profile uses PostgreSQL 15.20, duckdb_fdw 2.0.2 and libduckdb 2.0.1. It requires a same-host, read-only mount and cooperative readers.

## Measured results

| Synthetic fact rows | Native ATTACH | Native `postgres_query` | Vectorized psycopg |
| --- | ---: | ---: | ---: |
| 1M PostgreSQL heap | 2.46–2.83 s | 2.29–2.54 s | 7.84–7.89 s |
| 10M generated by a PostgreSQL view | 19.91–24.22 s | 20.47–27.86 s | 82.25–82.96 s |

Elapsed time includes extraction, validation, transformation and commit. Two runs per engine produced matching exact Gold results at each scale. The shared Linux amd64 Cloud host exposed three logical CPUs and an 8 GiB memory cgroup. The workload included two EXACT extracts, a dimension join, grouped sums and exact distinct counts. Runs used fresh targets and uncontrolled caches. The 10M profile used 1536 MiB of DuckDB memory after a lower-memory attempt exhausted its spill budget. It does not measure 10M-row heap I/O. DATE_BATCH increased projection time and file size on this workload. [Method, resource measurements and raw results](docs/QUALIFICATION.md)

## Release status

The available release is the **v0.1.0 source prerelease**. Main contains additional correctness and reliability improvements listed in the [changelog](CHANGELOG.md). Install from the source checkout using the quickstart. Signed native extraction and enforced FDW lock release for arbitrary readers remain production gates. [Release status](docs/RELEASE_CANDIDATE.md) · [Contributing](CONTRIBUTING.md) · [Security reporting](SECURITY.md)
