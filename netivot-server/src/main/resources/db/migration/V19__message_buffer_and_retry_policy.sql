-- V19: Message correlation buffer with TTL for out-of-order async callbacks
CREATE TABLE IF NOT EXISTS message_buffer (
    id              UUID PRIMARY KEY,
    tenant_id       VARCHAR(64) NOT NULL DEFAULT 'default',
    correlation_id  VARCHAR(255) NOT NULL,
    event_name      VARCHAR(255) NOT NULL,
    payload_json    JSONB NOT NULL DEFAULT '{}'::jsonb,
    idempotency_key VARCHAR(255),
    expires_at      TIMESTAMPTZ NOT NULL,
    consumed_at     TIMESTAMPTZ,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_message_buffer_idem
    ON message_buffer (tenant_id, correlation_id, idempotency_key)
    WHERE idempotency_key IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_message_buffer_pending
    ON message_buffer (tenant_id, correlation_id, created_at ASC)
    WHERE consumed_at IS NULL;

CREATE INDEX IF NOT EXISTS idx_message_buffer_expires
    ON message_buffer (expires_at)
    WHERE consumed_at IS NULL;
