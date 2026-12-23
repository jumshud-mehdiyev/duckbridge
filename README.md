# DuckBridge

[![CI](https://github.com/jumshud-mehdiyev/duckbridge/actions/workflows/verify.yml/badge.svg?branch=main)](https://github.com/jumshud-mehdiyev/duckbridge/actions/workflows/verify.yml)
[![Apache-2.0 license](https://img.shields.io/badge/license-Apache--2.0-blue)](LICENSE)
[![Python 3.12](https://img.shields.io/badge/python-3.12-blue)](docs/INSTALL.md)
[![v0.3.0 prerelease candidate](https://img.shields.io/badge/release-v0.3.0%20candidate-orange)](https://github.com/jumshud-mehdiyev/duckbridge/releases)

DuckBridge is a Python CLI for teams that need recurring analytics from PostgreSQL without running a separate warehouse for every workload. It extracts selected operational data into one native DuckDB file, applies versioned SQL and quality checks, and publishes a consistent set of analytical tables. Analysts can use the last successful publication when a batch fails.

## Install on Linux amd64

Use a prepared Linux host with glibc 2.28+, Python 3.12 with venv and ensurepip, and access to PyPI. Download the archive and checksum from the candidate workflow and verify the digest through a trusted channel. [Candidate builds](https://github.com/jumshud-mehdiyev/duckbridge/actions/workflows/package-installation.yml)

```bash
sha256sum -c duckbridge-0.3.0-linux-amd64.tar.gz.sha256
tar -xzf duckbridge-0.3.0-linux-amd64.tar.gz
cd duckbridge-0.3.0-linux-amd64
bash install.sh --online
```

Accept the guided setup to connect to PostgreSQL, choose a source table and optionally run the first extraction and enable a reviewed timer. Basic extraction requires no Git, virtual environment setup or YAML editing.

- **PostgreSQL DBAs** provision a scoped read-only login and TLS trust.
- **Data engineers** review discovered mappings, run a full refresh and approve scheduling or incremental settings.
- **Data analysts** validate the published tables and use a separately approved read-only access path.

[Installation and recovery](docs/INSTALL_ARCHIVE.md) · [Independent acceptance test](docs/USER_ACCEPTANCE.md)

## Where it fits

DuckBridge suits small data and platform teams that run internal reporting, scheduled extracts, or isolated analytical workloads from one or more PostgreSQL sources. It assumes a Linux host, local durable storage, one writer, and planned read/write windows. For continuous CDC, many distributed writers, a highly concurrent multi-tenant serving tier, or centrally managed warehouse capabilities, choose a system designed for those requirements.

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

Use a clean checkout, Bash, Python 3.12, and Docker with Compose v2. Docker is used for the synthetic source. Run these commands from the checkout root. The distribution is named `duckbridge-etl`. The Python import is `duckbridge`, and the CLI commands are `duckbridge` and `duckbridge-worker`. Build and install the wheel from the source checkout.

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install build==1.3.0
python -m build --wheel
python -m pip install ./dist/duckbridge_etl-0.3.0-py3-none-any.whl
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

DuckBridge processed **50 million physical PostgreSQL facts in 250.12 seconds** at the median, or about **200,000 facts/s**. Compared with the paired baseline, end-to-end ETL fell **39.0%**, publication fell **91.9%**, and sampled peak spill fell from **20.33 GiB to zero**. Each implementation ran three times per scale on free standard GitHub Actions runners with four CPU cores, four DuckDB threads, and 8 GiB configured DuckDB memory. The 50M optimized trials peaked at **8.47 GiB process RSS** and **14.55 GiB sampled cgroup memory**. The campaign added no infrastructure cost. [Methodology, exact comparisons and raw measurements](examples/benchmark/large_scale/performance-qualification.md)

![Paired 10M, 30M and 50M results. At 50M, median ETL fell from 410.04 to 250.12 seconds, publication from 152.46 to 12.38 seconds and sampled spill from 20.33 GiB to zero.](docs/images/paired-etl.png)

![On-demand analytical query timings at 50M for constrained PostgreSQL, parallel-enabled PostgreSQL and DuckDB. The joined daily summary took 179.02, 131.45 and 7.39 seconds respectively.](docs/images/paired-analytics-50m.png)

The analytical chart measures **on-demand queries**. PostgreSQL used 32 MiB per operator with parallelism disabled in the constrained profile and 64 MiB with up to three workers per gather plus the leader in the parallel-enabled profile. Optional **FDW serving reads precomputed Gold** and was checked for exact result parity separately. Host caches were uncontrolled. The capacity check excluded 100M. These are synthetic results for the tested workload and runner. [Qualification report and data tables](examples/benchmark/large_scale/performance-qualification.md)

## Release status

DuckBridge **v0.3.0** is a prerelease candidate. The supported deployment scope is the tested synthetic profile. Signed native extraction, enforceable FDW lock release for arbitrary readers, and representative production capacity and recovery remain qualification gates. [Release status](docs/RELEASE_CANDIDATE.md) · [Changelog](CHANGELOG.md) · [Security reporting](SECURITY.md)
