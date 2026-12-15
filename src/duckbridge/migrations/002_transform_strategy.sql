ALTER TABLE duckbridge_meta.dataset
    ADD COLUMN transform_options jsonb NOT NULL DEFAULT '{}'::jsonb;
