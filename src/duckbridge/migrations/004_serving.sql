ALTER TABLE duckbridge_meta.revision
    ADD COLUMN serving_target jsonb;
ALTER TABLE duckbridge_meta.serving_mapping
    ADD COLUMN allow_additive boolean NOT NULL DEFAULT false;
ALTER TABLE duckbridge_meta.pipeline_execution
    ADD COLUMN serving_receipt jsonb;
