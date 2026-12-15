# Security

## Trust boundaries

Only synthetic data is permitted in this project and all test environments. Use isolated local or CI PostgreSQL instances seeded from public, project-authored fixtures. Never point fixtures, runners or diagnostic commands at corporate or external production services. Keep production-style deployment examples generic and use placeholder secret references.

- Resolve connection credentials at runtime from environment references or mounted secret files. CI uses per-job synthetic credentials and masks them. Never commit secrets, include them in image layers or echo them in errors. Sanitize connection strings, SQL with sensitive literals, audit events and artifacts.
- Give extraction roles CONNECT on required databases, USAGE on designated schemas and SELECT on specifically allowed tables or views. Deny object creation, mutation, replication, superuser and broad predefined roles. Use read-only transactions as defense in depth. Verify TLS with hostname checking outside isolated local fixtures.
- Run DuckBridge as an unprivileged OS user. Restrict network egress to approved synthetic endpoints, enforce timeouts, and put spill, locks and state in dedicated writable directories. Mount config and SQL read-only and apply restrictive file permissions to state and backups. Validate paths against project roots and reject escapes. Use storage caps and retention.
- Accept transformation SQL from trusted reviewers. Bind values and quote identifiers with driver/engine APIs. Block runtime extension autoinstall/autoload and uncontrolled external filesystem or network access. Configure approved file operations through trusted code. DuckDB runs in process, so treat OS/container isolation as the control for hostile inputs.
- Place PostgreSQL serving in a separate isolated instance or security boundary with read-only Gold mounts, constrained external paths and no broad filesystem roles for consumers. Revoke unintended function and schema grants, qualify real least-privilege access, and reject serving approaches that require consumer privileges beyond the boundary. Extension installation belongs to an administrator in a qualification or approved deployment.
- GitHub Actions grants read-only token permissions by default. Pin actions and service images for releases. Run untrusted PRs without release credentials, cloud access or production secrets. Verify dependency consistency and audit Git history before release. Confine publishing permissions to reviewed release jobs.

Record actor or scheduler identity, config digest, checks, timestamps, outcome and revision in operational history. Apply configurable retention and keep backups and exported audit artifacts access-controlled. In the event of a suspected leak, revoke credentials, quarantine affected outputs, review access records and regenerate artifacts from synthetic data.

## Review checklist

Inspect tracked files and reachable history for secret literals, external database DSNs, private hosts, business-specific identifiers and copied implementation code. Public upstream references, generic schema names and synthetic fixtures are acceptable. Optional serving roles receive read access only to the approved Gold interface. An OS read-only mount protects file integrity but can expose Raw and Silver through the same catalog if arbitrary SQL, foreign server mappings or file access are granted. Test that serving users cannot bypass the Gold interface. Qualify the adapter with synthetic data only.
