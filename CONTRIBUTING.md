# Contributing to DuckBridge

Use the [issue templates](https://github.com/jumshud-mehdiyev/duckbridge/issues/new/choose) to describe a reproducible problem or a concrete workflow. Include the commit, Python and PostgreSQL versions, engine, and whether the metadata or serving profile is involved. Report vulnerabilities through the [security policy](SECURITY.md).

Use only project-authored synthetic data and isolated loopback databases. Keep credentials, private schemas, customer data and local databases out of commits and logs. Read [AGENTS.md](AGENTS.md) for workspace and test conventions.

## Run checks

From a clean checkout on Linux with Python 3.12 and Docker Compose v2:

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install '.[test]'
python -m pip check
ruff check .
ruff format --check .
mypy src
python -m pytest tests/unit
source examples/synthetic/local-env.sh
python -m pytest tests/integration
python -m build --wheel
bash tests/wheel-smoke.sh dist/duckbridge_etl-0.1.1-py3-none-any.whl
docker compose down -v
```

The basic integration run skips optional native, FDW and pool profiles when their fixtures are absent. The [test matrix](docs/TESTING_STRATEGY.md) describes how CI supplies them. For behavior changes, add a focused regression and report any skipped profile. Keep implementation small, preserve atomicity and recovery, and document configuration or migration implications. Open a focused pull request against main. Release tags and packaging publication are maintainer decisions.
