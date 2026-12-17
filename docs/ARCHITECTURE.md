# DuckBridge architecture

DuckBridge runs a deterministic dataset graph against one local native DuckDB workspace. PostgreSQL and DuckDB are required. The standalone CLI accepts YAML and trusted SQL. PostgreSQL metadata, the one-shot worker and PostgreSQL FDW serving are optional. Docker provides fixtures and Airflow is an optional example.

## Data flow and layers

```mermaid
flowchart LR
    A["PostgreSQL sources"] -->|"Read-only snapshots"| B["Typed extraction"]
    B -->|"Physical copy"| R["Raw: mapped source rows"]
    subgraph W["Required: one local DuckDB workspace"]
        R --> S["Silver: transformations"]
        S --> G["Gold: analytical results"]
        Q["Blocking quality checks"] --> P["Publication transaction"]
        G --> P
        P --> O["Stable tables, checkpoints and receipts"]
    end
    O --> N["Native DuckDB readers"]
    O -.->|"Optional mapped Gold reads"| F["PostgreSQL foreign tables"]
```

The configuration compiler rejects unknown fields, duplicate identifiers, dependency cycles and SQL relations outside the declared dependencies. The runner binds transformations to their candidate upstream relations. The psycopg engine uses read-only REPEATABLE READ and bounded fetches. Datasets use independent source snapshots. EXACT counts reconcile inside the dataset snapshot when enabled. Native ATTACH runs the count in PostgreSQL within its verified read-only extraction snapshot. Validated full-refresh candidates are promoted by rename in their target schema within the publication transaction.

Incremental and static/mutable scans verify the logical source UUID and update a checkpoint in the publication transaction. The incremental window is inclusive at both ends, with a bounded lookback and stable keys. Late writes outside that window need repair. Incremental hard deletes and tombstone application are out of scope. DATE_BATCH handles validated row-local projections with half-open date intervals. See [strategy contracts](STRATEGIES.md).

Optional native ATTACH and reviewed postgres_query run in an isolated extraction subprocess. A digest-verified extension stages a private native file. The writer imports and detaches it before it locks configuration and disables external access for the trusted transformations. Signed native deployment remains unqualified. Engine memory and spill limits do not bound total RSS or candidate file size. [Install and configure](INSTALL.md#native-extraction-opt-in)

## Optional metadata control plane

```mermaid
flowchart LR
    Y["Reviewed YAML and SQL"] -->|"Import and activate"| M["Optional PostgreSQL metadata"]
    S["Manual command, timer or dependency event"] --> R["Idempotent request"]
    R --> M
    M -->|"Pinned revision and session claim"| W["CLI or one-shot worker"]
    Y -->|"Standalone mode"| C["Standalone CLI"]
    W --> D["Native workspace"]
    C --> D
    D -.->|"Reconcile durable receipt"| M
```

PostgreSQL stores named pipelines, frozen definitions, attempts, scheduling policies and serving mappings for one local workspace. The CLI generates the same dataset plan in both modes. The worker can run from cron or systemd. An Airflow example submits an upstream-success event and request. PostgreSQL coordinates attempts and records effects. DuckDB owns native publication. See [metadata](METADATA.md) and [scheduling](SCHEDULING.md).

## Publication and recovery

```mermaid
flowchart TD
    L["Take local writer lock"] --> A["Persist native attempt evidence"]
    A --> B["Metadata mode: record RUNNING"]
    A -->|"Standalone"| E["Extract, transform and validate"]
    B --> E
    E -->|"Blocking failure"| R["Rollback before commit"]
    E -->|"Checks pass"| C["Commit tables, markers, cutoffs and receipt together"]
    C --> D["Close DuckDB writer"]
    D -->|"Metadata mode"| F["Mirror receipt and finish optional serving"]
    D -->|"Standalone"| S["Native publication complete"]
    F -->|"Acknowledgement lost"| X["Reconcile using the original receipt"]
```

Metadata workers hold a PostgreSQL session claim as well as the local writer lock. A killed pre-publication attempt can be classified from the native attempt record without assuming it committed. Once publication commits, reconciliation uses its durable receipt and does not replay the ETL. PostgreSQL catalog registration follows native publication and uses a separate transaction. A serving outcome can remain PARTIAL. Uncertain legacy attempts require a guarded decision under both locks. [Recovery procedure](METADATA.md#claims-outcomes-and-recovery)

## Optional Gold serving and trust boundaries

```mermaid
flowchart LR
    subgraph T["Trusted runner and source boundaries"]
        SRC["SELECT-only PostgreSQL source role"] --> R["Runner with reviewed configuration"]
        R --> D["Private DuckDB file: all layers"]
    end
    subgraph P["Optional PostgreSQL serving boundary"]
        S["Curated Gold foreign tables"] --> G["Scoped analyst role"]
    end
    D -->|"Same-host read-only mount"| S
    D -->|"Direct file access exposes the workspace"| N["Trusted native readers"]
```

The optional pinned FDW exposes approved Gold mappings without a second persistent heap. A direct DuckDB reader can access all layers in the file. The DuckDB lock mediates read/write handoff. An unexpected reader can cause a bounded busy exit, and DuckBridge leaves the reader connected. Plan separate read and write windows. See the [serving guide](SERVING.md), [security matrix](SECURITY.md), and [governance boundaries](GOVERNANCE.md).
