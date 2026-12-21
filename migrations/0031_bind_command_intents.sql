-- A claim survives an interrupted append, a missing completion cache and cache
-- retention. A null fingerprint reserves a legacy key whose inputs are unknown.
CREATE TABLE event_store.command_intents (
    tenant_id            UUID         NOT NULL,
    idempotency_key      TEXT COLLATE "C" NOT NULL,
    request_fingerprint  VARCHAR(80),
    claimed_utc          TIMESTAMPTZ  NOT NULL DEFAULT now(),
    CONSTRAINT pk_command_intents PRIMARY KEY (tenant_id, idempotency_key)
);

INSERT INTO event_store.command_intents (tenant_id, idempotency_key, claimed_utc)
SELECT tenant_id, idempotency_key, processed_utc FROM event_store.command_idempotency;
