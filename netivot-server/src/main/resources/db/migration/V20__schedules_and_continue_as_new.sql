-- V20: Continue-As-New linkage on workflow_executions and declarative Cron Schedules
ALTER TABLE workflow_executions
    ADD COLUMN IF NOT EXISTS continued_from_execution_id UUID,
    ADD COLUMN IF NOT EXISTS continued_to_execution_id UUID;

CREATE INDEX IF NOT EXISTS idx_executions_continued_from
    ON workflow_executions (continued_from_execution_id)
    WHERE continued_from_execution_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS workflow_schedules (
    id                      UUID PRIMARY KEY,
    tenant_id               VARCHAR(64) NOT NULL DEFAULT 'default',
    workflow_name           VARCHAR(255) NOT NULL,
    cron_expression         VARCHAR(128) NOT NULL,
    timezone                VARCHAR(64) NOT NULL DEFAULT 'UTC',
    payload_template_json   JSONB NOT NULL DEFAULT '{}'::jsonb,
    enabled                 BOOLEAN NOT NULL DEFAULT TRUE,
    next_run_at             TIMESTAMPTZ NOT NULL,
    last_run_at             TIMESTAMPTZ,
    last_execution_id       UUID,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_workflow_schedules_due
    ON workflow_schedules (next_run_at ASC)
    WHERE enabled = TRUE;

CREATE INDEX IF NOT EXISTS idx_workflow_schedules_tenant
    ON workflow_schedules (tenant_id, workflow_name);
