# Security and threat model

Use only project-authored synthetic data for development and qualification. The [root security policy](../SECURITY.md) explains how to report a vulnerability.

## Threat model

Protect PostgreSQL credentials and availability, the native DuckDB file and scratch data, frozen SQL and metadata, publication receipts, and approved Gold access. Treat pipeline authors, the execution account, and the database and filesystem administrators as trusted. Treat source values, ordinary serving logins and incidental local processes as lower trust. An OS account that can read the DuckDB file can read every layer. An administrator who controls the runner, metadata, native libraries or source identity can change the trusted inputs. The [trust boundary diagram](ARCHITECTURE.md#optional-gold-serving-and-trust-boundaries) shows where controls are enforced.

## Capability matrix

| Area | Implemented evidence | Deployment responsibility and residual risk |
| --- | --- | --- |
| Source access | Read-only snapshots, typed projections and sane timeout controls are exercised against synthetic PostgreSQL. The synthetic reader has scoped SELECT grants. [Fixture](../examples/synthetic/seed.sql) | Grant CONNECT, schema usage and SELECT on approved objects. Deny write, object creation, replication and broad roles. Coordinate aggregate capacity across runners. |
| Secret handling | Metadata stores environment variable names for connection references. Source failures use sanitized diagnostics. [Metadata](METADATA.md) | Inject DSNs at runtime through restricted service environments. Keep credentials out of YAML, SQL, trigger keys, backups and logs. The native helper inherits process environment access. |
| SQL and configuration | Validate dependencies, quote and bind identifiers and values, and lock down external access for transformations after native imports. [Architecture](ARCHITECTURE.md#data-flow-and-layers) | Approve configuration, SQL and extension artifacts as code. This is not a hostile SQL sandbox or an authorization layer for writable metadata. Limit egress and process privileges. |
| Filesystem | DuckBridge holds a POSIX writer lock and uses private scratch with cleanup leases. [Scheduling](SCHEDULING.md#operational-logs-and-cleanup) | Restrict directory ownership, mounts, lock files, spill, scratch, workspace and backup permissions. File-read access bypasses Gold-only authorization. Qualify locking on the actual storage. |
| Gold serving | Pinned FDW maps approved relations, verifies workspace identity and guards schema updates. Integration tests cover roles, no-copy file mounting, and handoff. [Serving](SERVING.md) | Verify effective login privileges, revoke grants explicitly at decommission, and qualify the server, FDW and mount independently. Stock USERSET retention can keep the native file locked. |
| Encryption | PostgreSQL connections use deployment DSNs. Synthetic tests do not establish transport or storage encryption. | Require verified TLS on applicable PostgreSQL connections, encrypted storage for workspace, scratch and backups, and appropriate key management. |
| Source identity | Checkpointed scans verify a source-owner UUID in the same snapshot. Mismatch or an unverified legacy checkpoint blocks advancement. [Identity and rebuild](STRATEGIES.md#verify-source-identity-and-rebuild) | Protect marker writes. Preserve the UUID only for a true continuation of the same source, and independently check replica catch-up. |
| Supply chain | Direct dependency pins, version-compatible native inputs and artifact digest checks limit drift. [Inventory](DEPENDENCIES.md) | Review hashes, notices and advisories for the deployed artifacts. Signed scanner and complete native/container inventories remain separate qualification work. |
| Recovery | Native receipts are atomic with publication. The worker reconciles before retrying and bounded busy exit leaves readers connected. [Metadata recovery](METADATA.md#claims-outcomes-and-recovery) | Keep a matched workspace and metadata backup pair. Confirm provenance before resolving ambiguous legacy attempts. Test actual power loss, resource exhaustion and restore requirements for the deployment. |

Production qualification needs representative capacity and restore drills, signed native deployment where used, and enforceable FDW reader release when required. Multi-tenant controls, cross-host locking and managed serving are unqualified. These controls do not establish compliance or certification.

Full-refresh candidates are created within the publication transaction. Native scratch is imported read-only and detached before the writer disables external access and locks configuration for transformations. A rollback discards uncommitted candidates and preserves the external-access seal. [Publication and security verification](../examples/benchmark/large_scale/performance-qualification.md)
