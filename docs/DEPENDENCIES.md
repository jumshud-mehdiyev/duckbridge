# Dependency inventory

The [CycloneDX 1.6 runtime SBOM](sbom/python-runtime.cdx.json) describes one clean Python 3.12 Linux amd64 installation of the local DuckBridge 0.1.1 wheel. It records resolved Python distributions, including the binary psycopg dependency. It is a snapshot of the tested environment. A later resolver may choose different transitive versions.

| Scope | Inventory and provenance |
| --- | --- |
| Python runtime | DuckDB 2.0.1, psycopg and psycopg-binary 3.3.10, PyYAML 6.0.2, Pydantic 2.11.9, and resolved dependencies listed in the SBOM. [Package pins](../pyproject.toml) |
| Build and tests | Setuptools 84.1.0, build 1.3.0, pytest 9.0.3, coverage 7.18.0, Ruff 0.13.2, mypy 1.18.2, and types-PyYAML 6.0.12.20250915. These tools are outside the runtime snapshot. |
| Native scanner | Source commits and selected headers are pinned in the [build script](../scripts/build-postgres-extension.sh). Signed production deployment remains unqualified. |
| Gold adapter and source fixture | See the [FDW build script](../scripts/build-serving-fdw.sh) and [PostgreSQL fixture definition](../examples/synthetic/Dockerfile). Optional native shared libraries, system packages, PostgreSQL, PgBouncer and container images need separate inventories. |

Generate from a fresh runtime environment after building the local wheel. The generator is a separate tool and is not installed in the runtime environment.

```bash
uv venv --python 3.12 .venv-sbom
uv pip install --python .venv-sbom/bin/python ./dist/duckbridge_etl-0.1.1-py3-none-any.whl
uvx --from cyclonedx-bom==9.0.2 cyclonedx-py environment .venv-sbom/bin/python \
  --pyproject pyproject.toml --output-reproducible --output-file /tmp/python-runtime.cdx.json
```

This inventory does not inspect compiled libraries embedded in Python wheels or establish advisory or licensing clearance. Review the resolved artifacts for the platform you intend to deploy. [Licensing boundaries](LICENSING.md) · [Security controls](SECURITY.md)
