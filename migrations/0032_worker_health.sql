-- Existing rows start aging at cutover. An event can describe a business fact
-- years older than the append, so occurred_utc is not a queue timestamp.
ALTER TABLE event_store.outbox
    ADD COLUMN enqueued_utc TIMESTAMPTZ NOT NULL DEFAULT now();
ALTER TABLE event_store.outbox ALTER COLUMN enqueued_utc SET DEFAULT clock_timestamp();

CREATE INDEX ix_outbox_last_sent ON event_store.outbox (sent_utc DESC)
    WHERE sent_utc IS NOT NULL;

-- Leave pre-upgrade progress unknown until a consumer actually delivers work.
ALTER TABLE read_models.projection_checkpoints
    ADD COLUMN last_success_utc TIMESTAMPTZ;
