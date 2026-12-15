# PostgreSQL metadata control plane

A control plane manages one native DuckDB workspace on one host. It can hold several named pipelines and several PostgreSQL source references. Each pipeline is a full-refresh DAG with one atomic DuckDB publication. The standalone `--config` workflow still runs from YAML without a metadata database. Serving mappings are stored and validated for Gold datasets. Serving registration and execution are outside this increment.

## Setup and migrations

Use an isolated PostgreSQL 15 database and a role with privileges to create and update the `duckbridge_meta` schema. Use an environment variable named `DUCKBRIDGE_METADATA_DSN` for the control-plane connection. Each source connection stores only a `dsn_env` reference. Set those variables in the runner environment with the source DSNs. Use source accounts restricted to SELECT on approved synthetic schemas and relations. Keep credentials out of YAML, SQL assets, request keys, and stored metadata.

Run `duckbridge metadata init` on a new metadata database and after installing a release that includes new migrations. The wheel includes the ordered SQL files under `duckbridge/migrations/`. PostgreSQL applies them under an advisory transaction lock and persists SHA-256 checksums. Init is repeatable and rejects unknown versions or modified applied migrations. Back up metadata and the DuckDB workspace before upgrading. Opening a supported older workspace for writing upgrades it transactionally to native catalog v5. Existing data, checkpoints and receipts remain readable. Old change checkpoints lack a verified source identity and require a rebuild before advancing. The migration does not infer receipts for old publications.

Use a distinct deployment role for the metadata schema where possible. Runtime orchestration writes execution rows and receipts. Direct revisions to activated rows are unsupported. A loaded revision is checked against the import digest and rejected if its contents differ. The first execution binds the canonical workspace path to a UUID stored in DuckDB. Move or restore the workspace only under external maintenance control. A backup copy carries the same UUID, so never run two copies with one control plane.

## Import and run

Activate the same environment used for standalone DuckBridge. The following commands assume an existing empty metadata database and the isolated synthetic source.

```bash
source examples/synthetic/local-env.sh
# Set DUCKBRIDGE_METADATA_DSN using the runner's secret configuration.
duckbridge metadata init
duckbridge metadata import examples/synthetic/config.yaml --pipeline synthetic
duckbridge metadata validate --pipeline synthetic --revision "$revision"
duckbridge metadata plan --pipeline synthetic --revision "$revision"
duckbridge metadata activate --pipeline synthetic --revision "$revision"
duckbridge metadata run --pipeline synthetic --request-key demo-001
duckbridge metadata history --pipeline synthetic
```

Set `revision` to the UUID printed by import. Validate and plan default to the active revision when `--revision` is omitted. Import leaves the active revision unchanged until explicit activation. It freezes validated source references, mappings, dependencies, rules, and SQL bytes after statement normalization. Relative workspace and extension paths resolve on import. Editing or removing the source YAML and SQL files after import does not affect execution. A new dataset needs a new revision, not a Python code change.

An optional `--pipeline-options FILE` YAML can store an explicit order and serving mappings. The order must contain every dataset once and respect the dependency graph. Omit it to use the standard planner order. Native Raw extraction prepares its candidates before configured SQL runs, under the existing capability boundary. The ordered step list describes dataset evaluation and publication dependencies.

```yaml
serving:
  - dataset: gold_customer_sales
    server_ref: reviewed
    schema_name: gold_api
    table_name: customer_sales
```

Migration 004 adds opt-in serving targets, additive refresh approval, and serving receipts. See [Gold serving](SERVING.md) for registration, validation, and recovery.

## Schema and relationship summary

| Table | Purpose |
| --- | --- |
| `workspace` | Singleton canonical path and bound DuckDB UUID. |
| `pipeline`, `revision` | Named pipeline, active revision pointer, digest and workspace engine options. Identical imports to one pipeline reuse the revision. |
| `source_connection`, `source_table` | Revision-scoped environment references, resource settings, and source relation and extraction policies. |
| `dataset`, `dataset_column`, `dataset_dependency`, `quality_rule`, `sql_asset` | Ordered mappings, dependency edges, rule policies, and frozen SQL in the same revision. |
| `pipeline_step`, `serving_mapping` | Ordered dataset steps and revision-scoped Gold destination mappings. |
| `execution_request`, `pipeline_execution`, `step_execution` | Pipeline-scoped idempotency key, pinned revision, run state, and observed per-dataset outcomes and metrics. |
| `publication_receipt` | PostgreSQL mirror keyed by run UUID. The matching DuckDB record uses the UUID in hex form. |
| `schema_migration` | Applied PostgreSQL schema versions and their checksums. |

Composite foreign keys keep references in the same revision. Revisions are immutable through the CLI. Connection settings belong to the source, and engine, load type, strategy, and count mode stay on each source-table mapping. Stored SQL passes the same validation and execution restrictions as standalone SQL.

## Claims, outcomes, and recovery

Use a stable request key per logical invocation. A repeated key in the same pipeline returns the recorded attempt and pinned revision, even after activation changes. Use a new key only for an intentionally new attempt. Manual execution does not automatically retry. The optional worker can retry a queued request only after confirming a configured eligible failure. See [scheduling](SCHEDULING.md). A PostgreSQL session advisory lock serializes claims for this workspace, and the existing DuckDB writer lock remains authoritative for local writes. Both locks span claim, execution and finalization. If the PostgreSQL session drops while the worker still owns DuckDB, another claimant or reconciler cannot take over that workspace.

| State | Evidence |
| --- | --- |
| `RUNNING` | The request and attempt were recorded. If the worker disappears before recording another state, this can be stale. |
| `SUCCESS` | A matching DuckDB receipt was confirmed, any configured serving effects were verified, and PostgreSQL finalized the step logs. |
| `FAILED` | DuckDB recorded failure or abandonment and no matching publication receipt exists. |
| `PARTIAL` | PostgreSQL has mirrored a verified DuckDB receipt. Step finalization or configured serving effects are pending. |
| `UNCERTAIN` | The commit outcome could not be verified. A CLI response may report this while PostgreSQL still shows `RUNNING` if the connection was lost. |

DuckDB inserts its append-only receipt in the same transaction as the Raw, Silver, and Gold table replacements and successful local audit. PostgreSQL subsequently mirrors that receipt and finalizes step logs in separate transactions. This is reconciliation across database boundaries, with no distributed transaction commit. Step logs report observed work, including rollback and failures. A step with no durable evidence remains `UNOBSERVED`.

If a run stops, inspect `metadata history` and invoke:

```sh
duckbridge metadata reconcile --pipeline synthetic --request-key demo-001
```

Reconciliation acquires both locks before classifying unfinished work. It uses the bound workspace identity, the pinned revision, and the original run's receipt. It can recover an older core-only commit after the latest table markers advance. Serving reconciliation additionally verifies that the mapped publication is still current. If the workspace or the local attempt record is missing, keep the outcome uncertain. Resolve workspace availability or identity before attempting another reconciliation. Reconciliation never reruns the pipeline. A completed request exits 0 on success or 3 on failure. Busy work exits 4. Recorded running, partial, and uncertain states exit 5. Ctrl-C exits 130.


### Resolve a missing legacy attempt

The runner persists a native attempt row before it commits the PostgreSQL RUNNING record. After process termination, a reconciler holding both locks can abandon an uncommitted attempt and apply the configured retry policy. A durable publication receipt still takes precedence and is never replayed automatically.

An older runner could commit RUNNING before creating any native attempt row. If ordinary reconciliation returns `UNCERTAIN/local_attempt_missing`, pause workers and verify the original workspace and matched backups. Confirm from deployment and recovery evidence that this attempt never published. Absence from a restored or incomplete file alone cannot establish that fact. Use the exact run UUID from history:

```sh
duckbridge metadata reconcile --pipeline synthetic --request-key REQUEST \
  --abandon-missing-attempt RUN_UUID
```

The command holds both locks and requires a matching uncertain run and workspace identity. It refuses a native attempt, native publication marker, or native or metadata receipt. It records `FAILED/operator_abandoned_missing_attempt`, which does not qualify for automatic retry. Leave unresolved outcomes uncertain when provenance cannot be established. If an operator later decides to run the work again, submit a new request only after verifying the source and target.
