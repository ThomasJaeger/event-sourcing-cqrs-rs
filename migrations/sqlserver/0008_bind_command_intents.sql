-- Match the exact key bytes indexed by 0007, including case and trailing spaces.
-- A null fingerprint reserves a legacy key whose inputs are unknown.
CREATE TABLE event_store.command_intents (
    tenant_id              UNIQUEIDENTIFIER NOT NULL,
    idempotency_key_bytes  VARBINARY(200)   NOT NULL,
    request_fingerprint    VARCHAR(80)      NULL,
    claimed_utc            DATETIMEOFFSET   NOT NULL
        CONSTRAINT df_command_intents_claimed_utc DEFAULT SYSUTCDATETIME(),
    CONSTRAINT pk_command_intents PRIMARY KEY CLUSTERED (tenant_id, idempotency_key_bytes)
);
GO

INSERT INTO event_store.command_intents (tenant_id, idempotency_key_bytes, claimed_utc)
SELECT tenant_id, idempotency_key_bytes, processed_utc FROM event_store.command_idempotency;
GO
