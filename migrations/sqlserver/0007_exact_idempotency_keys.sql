-- Keep the readable UTF-8 key from 0003. Its case-insensitive collation and
-- SQL padding rules cannot distinguish all the keys in event metadata.
-- Index the original bytes, including trailing spaces, alongside the tenant.
ALTER TABLE event_store.command_idempotency
    ADD idempotency_key_bytes AS CONVERT(VARBINARY(200), idempotency_key) PERSISTED NOT NULL;
GO

ALTER TABLE event_store.command_idempotency DROP CONSTRAINT pk_command_idempotency;
ALTER TABLE event_store.command_idempotency
    ADD CONSTRAINT pk_command_idempotency PRIMARY KEY CLUSTERED (tenant_id, idempotency_key_bytes);
