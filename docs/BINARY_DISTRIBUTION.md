# Linux amd64 binary distribution review

The application-only install candidate contains DuckBridge's Apache-2.0 application wheel, installer, templates, runtime inventory, and hash locks. It fetches the pinned third-party wheels directly from their upstream PyPI distribution with `--online`. No third-party native binaries are in that candidate. After verifying the externally supplied archive digest, use this path for a connected installation. For an air-gapped installation build a private wheelhouse from the same upstream artifacts and transfer it within the authorized organization. Public redistribution of the full wheelhouse remains gated.

## Exact wheels

The [runtime lock](../packaging/linux/runtime-lock.txt) records each CPython 3.12 Linux amd64 artifact SHA-256. The [runtime SBOM](sbom/python-runtime.cdx.json) records package versions and declared licenses. The installer verifies individual files and the offline archive preserves both wheel metadata and its license files. The Python SBOM does not account for bundled ELF components.

| Wheel | Declared license | Distribution considerations |
| --- | --- | --- |
| DuckDB 2.0.1 | MIT | Preserve notices. A binary third-party inventory of its embedded components remains required for full-wheelhouse distribution. |
| psycopg 3.3.10 and psycopg-binary 3.3.10 | LGPL-3.0-only | Preserve license texts and notices and provide verifiable corresponding source, including build and modification material for the shipped binaries, under the applicable terms. Keep recipient replacement/relinking and reverse-engineering rights. |
| Pydantic 2.11.9, pydantic-core 2.33.2, PyYAML 6.0.2, annotated-types 0.8.0, typing-inspection 0.4.5 | MIT | Preserve wheel license and copyright notices. The native pydantic-core and PyYAML wheels also require binary-component review. |
| typing-extensions 4.16.0 | PSF-2.0 | Preserve required notices and license. |

The exact psycopg-binary wheel contains `libpq`, OpenSSL (`libssl`, `libcrypto`), Kerberos and GSSAPI libraries, `libcrypt`, `libkeyutils`, LDAP and BER, SASL, and two `libcom_err` binaries. Its license directory contains a single `LICENSE.txt`. A package-level LGPL designation and an upstream repository link do not establish exact source parity or provide a license/notice inventory for those ELF files. Before distributing the offline bundle, identify the exact versions, distribution patches, build inputs and applicable terms for these libraries and other native dependencies. Collect corresponding source or another license-permitted delivery mechanism, the actual notices and a binary SBOM for the shipped artifacts. Verify that recipients can replace relevant libraries under the distribution terms. This review found no verified mapping of the bundled ELF files to corresponding sources. The release packaging workflow uploads the application-only candidate and checksum so release reviewers can install without redistributing that wheelhouse.

Neither candidate includes the optional PostgreSQL scanner or FDW. They have separate artifact and deployment gates. No archive is attached to a GitHub release by the packaging workflow.
