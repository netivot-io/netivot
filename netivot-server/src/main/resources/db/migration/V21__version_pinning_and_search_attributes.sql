-- V21: Workflow Version Pinning, Search Attributes (GIN) and temporal BRIN indexing
ALTER TABLE workflow_executions
    ADD COLUMN IF NOT EXISTS definition_checksum VARCHAR(64),
    ADD COLUMN IF NOT EXISTS versioning_mode VARCHAR(32) NOT NULL DEFAULT 'PINNED',
    ADD COLUMN IF NOT EXISTS search_attributes JSONB NOT NULL DEFAULT '{}'::jsonb;

CREATE INDEX IF NOT EXISTS idx_executions_search_attrs_gin
    ON workflow_executions USING GIN (search_attributes jsonb_path_ops);

CREATE INDEX IF NOT EXISTS idx_executions_created_brin
    ON workflow_executions USING BRIN (created_at);

CREATE INDEX IF NOT EXISTS idx_workflow_events_created_brin
    ON workflow_events USING BRIN (created_at);
