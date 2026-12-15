# Licensing review

## Proposed source release

This branch proposes Apache-2.0 for DuckBridge project-owned source. The standard license text is included in the package. Before approving the PR or distributing the source, the owner must confirm the right to license all contributions and examples, review existing copyright and attribution obligations, and approve the applicable notices. Git authorship and a synthetic-data policy do not establish copyright ownership. The branch is for review pending that approval.

## Dependency and distribution boundaries

The DuckBridge wheel contains the Python application, SQL migrations and its license. Python dependencies are installed separately through package metadata. The native scanner and FDW are built and deployed separately.

| Component reviewed | License evidence and scope |
| --- | --- |
| DuckDB 2.0.1 | MIT in the pinned upstream source. [License](https://github.com/duckdb/duckdb/blob/8d78114e90a53823803660bf821f6073ac87da8c/LICENSE) |
| psycopg and psycopg-binary 3.3.10 | LGPL-3.0-only per installed wheel metadata and license files. Preserve the packages' notices and review LGPL corresponding-source and relinking requirements before redistributing them in a bundle. [Upstream project](https://github.com/psycopg/psycopg) |
| PyYAML 6.0.2 and Pydantic 2.11.9 | MIT per upstream license or installed metadata. The sampled transitive packages pydantic-core, annotated-types and typing-inspection also report MIT. typing-extensions reports PSF-2.0. |
| PostgreSQL and libpq | PostgreSQL License upstream. Review the precise binary's bundled libraries and notices separately. [License](https://www.postgresql.org/about/licence/) |
| Optional native PostgreSQL scanner and Gold FDW | MIT at the pinned upstream revisions. The builds also use other upstream sources and linked libraries. Review the corresponding lock, notices and binary bill of materials before shipping any scanner, FDW, container image or offline dependency bundle. [Scanner](https://github.com/duckdb/duckdb-postgres/tree/8b9d0bbe8de4c57fb90d9e2530f9ce39f8c4baf3) · [FDW](https://github.com/alitrack/duckdb_fdw/tree/4c444d19f80eace50bc09fa3ec766e8ca2cf667d) |

This review covers the direct runtime dependencies, the sampled installed transitive set and the pinned optional upstream projects. A binary-level compliance audit of upstream wheels, toolchains, libraries and container images remains open for any future redistribution of those artifacts. Recheck licenses for the locked artifact set before any such release.

## Naming and history privacy

The PyPI JSON and Simple API endpoints both returned HTTP 404 for `duckbridge-etl` during review. Recheck availability before publishing. The name has not been reserved. DuckBridge, the `duckbridge` import, and the two CLI commands retain their names.

Historical commits on main contain non-noreply author or committer metadata. Review those identities before changing visibility. To locate affected commits without printing addresses, use:

```sh
git log origin/main --format='%h %ae %ce' |
  awk '$2 !~ /noreply/ || $3 !~ /noreply/ {print $1}'
```

Historical identifiers and addresses stay in Git history. Any change to that history requires separate authorization.
