# Data governance

This guide separates evidence DuckBridge records from policies an organization must operate.

| Area | Implemented controls | Deployment responsibilities and limits |
| --- | --- | --- |
| Versioned metadata | YAML v1 validation, frozen PostgreSQL revisions and config/SQL digests. A metadata request refers to its selected revision. | Review and approve configuration through the deployment process. Application checksums detect mismatches and do not replace database privileges. |
| Dataset lineage | Declared dependencies and ordered pipeline steps identify how Raw, Silver and Gold datasets are produced. | Keep source and SQL definitions under review. This is dataset-level dependency lineage. There is no automatic column-level lineage or business glossary. |
| Quality and schema | Typed mappings, blocking or warning rules, EXACT count where configured, and Gold schema signatures for serving. | Define keys, bounds and business rules. Approve compatible additions and coordinate schema retirement. The engine does not discover data classification. |
| Execution audit | Requests, attempts, timings, counts, rule results and sanitized outcomes are recorded in workspace history and optional metadata. | Restrict audit access and archive evidence as needed. Actor attribution, centralized approvals and tamper-evident storage are outside the implemented contract. |
| Publication traceability | Native receipts and per-table publication markers link outputs to a run. Source UUID and cutoff travel with change checkpoints. | Preserve native and metadata backups together and verify recovery. A receipt establishes a recorded publication in its workspace, not the legal origin or handling status of data. |
| Ownership and classification | Dataset IDs and configuration are stable places to reference external policies. | Assign data owners and classifications externally. DuckBridge does not enforce classifications or provision enterprise policy controls. |
| Retention and deletion | The scheduler can prune old terminal operational events. Full refresh can remove source rows absent from the new authoritative snapshot. | Define retention across native files, backups, receipts, metadata and logs. Incremental hard deletes, automatic deletion propagation and deletion from historical backups are not implemented. |
| Access controls | Source grants are external. Optional serving registers approved Gold mappings with scoped PostgreSQL roles. | Direct file readers can access all native layers. Enforce access with database and OS controls. Review effective login grants and revoke them explicitly when retiring mappings. |

Prioritize tested role separation, explicit publication retirement, and an export of dataset dependencies for existing catalogs. Consider ownership fields or column-level lineage only when a deployment has a concrete need. See [metadata](METADATA.md), [security](SECURITY.md), and [production adoption](../PRODUCTION_ADOPTION.md).

Full-refresh candidate promotion commits the validated tables, publication IDs, checkpoint changes and receipt together. A failed promotion preserves the previous publication. Reconciliation still uses the committed DuckDB receipt to settle external metadata and serving outcomes. [Publication contract](ARCHITECTURE.md)
