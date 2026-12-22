-- The migration time is the first reliable observation of legacy pending work.
ALTER TABLE event_store.outbox ADD enqueued_utc DATETIMEOFFSET NOT NULL
    CONSTRAINT df_outbox_enqueued_utc DEFAULT SYSUTCDATETIME();
GO

CREATE INDEX ix_outbox_last_sent ON event_store.outbox (sent_utc DESC)
    WHERE sent_utc IS NOT NULL;
GO
