CREATE TABLE duckbridge_meta.workspace (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    path text NOT NULL,
    duckdb_id uuid
);
CREATE TABLE duckbridge_meta.pipeline (
    pipeline_key text PRIMARY KEY,
    active_revision uuid
);
CREATE TABLE duckbridge_meta.revision (
    revision_id uuid PRIMARY KEY,
    pipeline_key text NOT NULL REFERENCES duckbridge_meta.pipeline,
    digest text NOT NULL,
    config_version integer NOT NULL CHECK (config_version = 1),
    workspace_options jsonb NOT NULL,
    postgres_extension jsonb,
    imported_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (pipeline_key, revision_id),
    UNIQUE (pipeline_key, digest)
);
ALTER TABLE duckbridge_meta.pipeline ADD FOREIGN KEY (pipeline_key, active_revision)
    REFERENCES duckbridge_meta.revision (pipeline_key, revision_id);
CREATE TABLE duckbridge_meta.sql_asset (
    revision_id uuid REFERENCES duckbridge_meta.revision,
    path text,
    body text NOT NULL,
    PRIMARY KEY (revision_id, path)
);
CREATE TABLE duckbridge_meta.source_connection (
    revision_id uuid REFERENCES duckbridge_meta.revision,
    source_key text,
    secret_env text NOT NULL CHECK (secret_env ~ '^[A-Z_][A-Z0-9_]*$'),
    options jsonb NOT NULL,
    PRIMARY KEY (revision_id, source_key)
);
CREATE TABLE duckbridge_meta.dataset (
    revision_id uuid REFERENCES duckbridge_meta.revision,
    dataset_key text,
    layer text NOT NULL CHECK (layer IN ('raw','silver','gold')),
    table_name text NOT NULL,
    sql_path text,
    contract_version integer NOT NULL,
    PRIMARY KEY (revision_id, dataset_key),
    UNIQUE (revision_id, layer, table_name),
    FOREIGN KEY (revision_id, sql_path) REFERENCES duckbridge_meta.sql_asset
);
CREATE TABLE duckbridge_meta.source_table (
    revision_id uuid,
    dataset_key text,
    source_key text NOT NULL,
    schema_name text NOT NULL,
    table_name text NOT NULL,
    options jsonb NOT NULL,
    PRIMARY KEY (revision_id, dataset_key),
    FOREIGN KEY (revision_id, dataset_key) REFERENCES duckbridge_meta.dataset,
    FOREIGN KEY (revision_id, source_key) REFERENCES duckbridge_meta.source_connection
);
CREATE TABLE duckbridge_meta.dataset_column (
    revision_id uuid,
    dataset_key text,
    ordinal integer CHECK (ordinal > 0),
    source_name text NOT NULL,
    target_name text NOT NULL,
    data_type text NOT NULL,
    nullable boolean NOT NULL,
    PRIMARY KEY (revision_id, dataset_key, ordinal),
    FOREIGN KEY (revision_id, dataset_key) REFERENCES duckbridge_meta.dataset
);
CREATE TABLE duckbridge_meta.dataset_dependency (
    revision_id uuid,
    dataset_key text,
    ordinal integer CHECK (ordinal > 0),
    dependency_key text NOT NULL CHECK (dependency_key <> dataset_key),
    PRIMARY KEY (revision_id, dataset_key, ordinal),
    UNIQUE (revision_id, dataset_key, dependency_key),
    FOREIGN KEY (revision_id, dataset_key) REFERENCES duckbridge_meta.dataset,
    FOREIGN KEY (revision_id, dependency_key) REFERENCES duckbridge_meta.dataset
);
CREATE TABLE duckbridge_meta.quality_rule (
    revision_id uuid,
    dataset_key text,
    ordinal integer CHECK (ordinal > 0),
    rule_key text NOT NULL,
    sql_path text,
    options jsonb NOT NULL,
    PRIMARY KEY (revision_id, dataset_key, ordinal),
    UNIQUE (revision_id, dataset_key, rule_key),
    FOREIGN KEY (revision_id, dataset_key) REFERENCES duckbridge_meta.dataset,
    FOREIGN KEY (revision_id, sql_path) REFERENCES duckbridge_meta.sql_asset
);
CREATE TABLE duckbridge_meta.pipeline_step (
    revision_id uuid,
    ordinal integer CHECK (ordinal > 0),
    dataset_key text NOT NULL,
    PRIMARY KEY (revision_id, ordinal),
    UNIQUE (revision_id, dataset_key),
    FOREIGN KEY (revision_id, dataset_key) REFERENCES duckbridge_meta.dataset
);
CREATE TABLE duckbridge_meta.serving_mapping (
    revision_id uuid,
    dataset_key text NOT NULL,
    server_ref text NOT NULL,
    schema_name text,
    table_name text,
    PRIMARY KEY (revision_id, schema_name, table_name),
    FOREIGN KEY (revision_id, dataset_key) REFERENCES duckbridge_meta.dataset
);
CREATE TABLE duckbridge_meta.execution_request (
    request_id uuid PRIMARY KEY,
    pipeline_key text NOT NULL,
    request_key text NOT NULL,
    revision_id uuid NOT NULL,
    requested_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (pipeline_key, request_key),
    UNIQUE (request_id, revision_id),
    FOREIGN KEY (pipeline_key, revision_id)
        REFERENCES duckbridge_meta.revision (pipeline_key, revision_id)
);
CREATE TABLE duckbridge_meta.pipeline_execution (
    run_id uuid PRIMARY KEY,
    request_id uuid NOT NULL UNIQUE,
    revision_id uuid NOT NULL,
    state text NOT NULL CHECK (state IN ('RUNNING','SUCCESS','FAILED','PARTIAL','UNCERTAIN')),
    diagnostic text,
    started_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    finished_at timestamptz,
    UNIQUE (run_id, revision_id),
    FOREIGN KEY (request_id, revision_id) REFERENCES duckbridge_meta.execution_request (request_id, revision_id)
);
CREATE TABLE duckbridge_meta.step_execution (
    run_id uuid,
    revision_id uuid NOT NULL,
    dataset_key text,
    state text NOT NULL CHECK (state IN ('SUCCESS','FAILED','ROLLED_BACK','UNOBSERVED')),
    row_count bigint,
    streamed_count bigint,
    source_count bigint,
    duration_ms bigint,
    diagnostic text,
    PRIMARY KEY (run_id, dataset_key),
    FOREIGN KEY (run_id, revision_id) REFERENCES duckbridge_meta.pipeline_execution (run_id, revision_id),
    FOREIGN KEY (revision_id, dataset_key) REFERENCES duckbridge_meta.pipeline_step (revision_id, dataset_key)
);
CREATE TABLE duckbridge_meta.publication_receipt (
    run_id uuid PRIMARY KEY REFERENCES duckbridge_meta.pipeline_execution,
    duckdb_id uuid NOT NULL,
    config_digest text NOT NULL,
    sql_digest text NOT NULL,
    recorded_at timestamptz NOT NULL,
    observed_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
