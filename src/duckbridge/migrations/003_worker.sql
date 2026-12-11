ALTER TABLE duckbridge_meta.revision ADD COLUMN schedule_options jsonb NOT NULL DEFAULT '{}'::jsonb;
ALTER TABLE duckbridge_meta.execution_request ADD COLUMN correlation_key text;
ALTER TABLE duckbridge_meta.execution_request ADD COLUMN queued boolean NOT NULL DEFAULT false;
ALTER TABLE duckbridge_meta.pipeline_execution DROP CONSTRAINT pipeline_execution_request_id_key;
ALTER TABLE duckbridge_meta.pipeline_execution ADD COLUMN attempt_no integer NOT NULL DEFAULT 1
    CHECK (attempt_no > 0);
ALTER TABLE duckbridge_meta.pipeline_execution ADD UNIQUE (request_id, attempt_no);
ALTER TABLE duckbridge_meta.pipeline_execution ADD COLUMN current_step text;
ALTER TABLE duckbridge_meta.step_execution DROP CONSTRAINT step_execution_state_check;
ALTER TABLE duckbridge_meta.step_execution ADD CHECK (
    state IN ('SUCCESS','FAILED','ROLLED_BACK','UNOBSERVED','RUNNING','PREPARED')
);
CREATE TABLE duckbridge_meta.external_event (
    pipeline_key text REFERENCES duckbridge_meta.pipeline,
    dependency_key text,
    event_id text,
    correlation_key text NOT NULL,
    succeeded boolean NOT NULL,
    received_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (pipeline_key,dependency_key,event_id)
);
CREATE INDEX external_event_satisfaction ON duckbridge_meta.external_event
    (pipeline_key,correlation_key,dependency_key) WHERE succeeded;
CREATE TABLE duckbridge_meta.execution_event (
    event_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id uuid NOT NULL REFERENCES duckbridge_meta.pipeline_execution,
    dataset_key text,
    event_kind text NOT NULL,
    fields jsonb NOT NULL,
    observed_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX execution_event_history ON duckbridge_meta.execution_event (run_id,event_id);
