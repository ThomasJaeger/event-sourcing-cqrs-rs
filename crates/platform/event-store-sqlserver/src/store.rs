//! Hand-rolled T-SQL over tiberius, the statements the C# `SqlServerEventStore` runs (ADR 0014).
//! Pattern from Chapter 8.

use chrono::{DateTime, FixedOffset};
use kernel::{
    AppendError, EventMetadata, EventStore, InvalidAppend, NewEvent, ReadError, RecordedEvent,
    StreamId, StreamWindow, as_system_text_json, validate_append, validate_process_manager_append,
};
use tiberius::{Row, ToSql};
use uuid::Uuid;

use crate::pool::Client;
use crate::sql::{SqlError, column, instant, offset, only_row};
use crate::{PoolError, SqlServerPool};

/// The `sp_getapplock` resource every append takes, in both implementations. Holding it across
/// the head check and the inserts makes global positions rise in commit order (the C#
/// reference's ADR 0044). IDENTITY draws a position before the transaction commits, and under
/// `READ_COMMITTED_SNAPSHOT` a reader tailing the log reads past a position that has not
/// committed yet, so without the lock it would skip an append that commits late.
pub const APPEND_LOCK_RESOURCE: &str = "esrcq_event_append";

/// The columns every read selects, in the order [`recorded`] reads them.
macro_rules! event_columns {
    () => {
        "global_position, stream_id, stream_version, event_id, event_type, event_version, \
         payload, metadata, occurred_utc"
    };
}

#[derive(Clone, Debug)]
pub struct SqlServerEventStore {
    pool: SqlServerPool,
}

impl SqlServerEventStore {
    /// The pool must point at a database the migration runner has brought up to date.
    pub fn new(pool: SqlServerPool) -> Self {
        Self { pool }
    }
}

impl EventStore for SqlServerEventStore {
    async fn append(
        &self,
        stream: &StreamId,
        expected_version: u32,
        events: &[NewEvent],
    ) -> Result<(), AppendError> {
        validate_append(stream, expected_version, events)?;
        self.append_rows(stream, expected_version, events, Outbox::Write)
            .await
    }

    async fn read_stream(
        &self,
        stream: &StreamId,
        after_version: u32,
    ) -> Result<Vec<RecordedEvent>, ReadError> {
        self.read_rows(stream, after_version).await
    }

    // The limit bounds what crosses the wire, and the one row past it only says the stream holds
    // more, as C#'s bounded reader has it.
    async fn read_stream_window(
        &self,
        stream: &StreamId,
        max_count: u32,
    ) -> Result<StreamWindow, ReadError> {
        let rows = self
            .select(
                concat!(
                    "SELECT TOP (@P2) ",
                    event_columns!(),
                    " FROM event_store.events \
                     WHERE stream_id = \
                         CONVERT(VARCHAR(8000), @P1 COLLATE Latin1_General_100_CI_AS_SC_UTF8) \
                     ORDER BY stream_version"
                ),
                &[&stream.as_str(), &(i64::from(max_count) + 1)],
            )
            .await?;
        let window = max_count as usize;
        Ok(StreamWindow {
            events: rows
                .iter()
                .take(window)
                .map(recorded)
                .collect::<Result<_, _>>()?,
            has_more: rows.len() > window,
        })
    }

    async fn read_all(
        &self,
        after_position: i64,
        max_count: u32,
    ) -> Result<Vec<RecordedEvent>, ReadError> {
        let rows = self
            .select(
                concat!(
                    "SELECT TOP (@P2) ",
                    event_columns!(),
                    " FROM event_store.events \
                     WHERE global_position > @P1 AND stream_id NOT LIKE 'pm-%' \
                     ORDER BY global_position"
                ),
                &[&after_position, &i64::from(max_count)],
            )
            .await?;
        rows.iter().map(recorded).collect()
    }

    // The same table, lock and version constraint as an aggregate's append, minus the outbox row
    // (the C# reference's ADR 0013).
    async fn append_process_manager_events(
        &self,
        stream: &StreamId,
        expected_version: u32,
        events: &[NewEvent],
    ) -> Result<(), AppendError> {
        validate_process_manager_append(stream, expected_version, events)?;
        self.append_rows(stream, expected_version, events, Outbox::Skip)
            .await
    }

    async fn read_process_manager_stream(
        &self,
        stream: &StreamId,
        after_version: u32,
    ) -> Result<Vec<RecordedEvent>, ReadError> {
        if !stream.is_process_manager() {
            return Err(ReadError::NotAProcessManagerStream {
                stream: stream.clone(),
            });
        }
        self.read_rows(stream, after_version).await
    }
}

/// Whether an append publishes its events through the outbox. Aggregate events do; a
/// workflow's coordination state does not.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Outbox {
    Write,
    Skip,
}

/// How an append transaction ended without a failure.
enum Written {
    Committed,
    /// The stream's head was not the expected version, and the transaction rolled back.
    Stale,
}

impl SqlServerEventStore {
    async fn append_rows(
        &self,
        stream: &StreamId,
        expected_version: u32,
        events: &[NewEvent],
        outbox: Outbox,
    ) -> Result<(), AppendError> {
        if events.is_empty() {
            return Ok(());
        }
        let rows = events
            .iter()
            .enumerate()
            .map(|(index, event)| EventRow::from_new(index, event))
            .collect::<Result<Vec<_>, _>>()?;

        let mut session = self
            .pool
            .acquire()
            .await
            .map_err(|error| storage(SqlError::Pool(error)))?;
        // On a failure the session drops with its transaction open: SQL Server rolls the
        // transaction back and releases the lock when the session ends. A cancelled append ends
        // the same way, so it lands whole or not at all.
        let written = write(session.client(), stream, expected_version, &rows, outbox)
            .await
            .map_err(|error| translate(error, stream, expected_version))?;
        session.release();
        match written {
            Written::Committed => Ok(()),
            Written::Stale => Err(AppendError::Concurrency {
                stream: stream.clone(),
                expected_version,
            }),
        }
    }

    async fn read_rows(
        &self,
        stream: &StreamId,
        after_version: u32,
    ) -> Result<Vec<RecordedEvent>, ReadError> {
        let rows = self
            .select(
                concat!(
                    "SELECT ",
                    event_columns!(),
                    " FROM event_store.events \
                     WHERE stream_id = \
                         CONVERT(VARCHAR(8000), @P1 COLLATE Latin1_General_100_CI_AS_SC_UTF8) \
                       AND stream_version > @P2 \
                     ORDER BY stream_version"
                ),
                &[&stream.as_str(), &i64::from(after_version)],
            )
            .await?;
        rows.iter().map(recorded).collect()
    }

    /// Runs one query on a session of its own and returns its rows. No transaction and no
    /// isolation hint: under `READ_COMMITTED_SNAPSHOT` a read takes a committed snapshot and never
    /// waits on an append in flight.
    async fn select(
        &self,
        sql: &'static str,
        params: &[&dyn ToSql],
    ) -> Result<Vec<Row>, ReadError> {
        let read_failed = |error: SqlError| ReadError::Storage(Box::new(error));
        let mut session = self
            .pool
            .acquire()
            .await
            .map_err(|error: PoolError| read_failed(error.into()))?;
        let rows = async {
            session
                .client()
                .query(sql, params)
                .await?
                .into_first_result()
                .await
        }
        .await
        .map_err(|error| read_failed(error.into()))?;
        session.release();
        Ok(rows)
    }
}

/// The whole append transaction: the lock and the head in one round trip, then every event and
/// its outbox row. On `Stale` the transaction is rolled back; on an error it is left open for
/// the caller to drop with the session.
async fn write(
    client: &mut Client,
    stream: &StreamId,
    expected_version: u32,
    rows: &[EventRow<'_>],
    outbox: Outbox,
) -> Result<Written, SqlError> {
    client.begin_transaction().await?;
    if lock_and_read_head(client, stream).await? != i64::from(expected_version) {
        client.rollback_transaction().await?;
        return Ok(Written::Stale);
    }
    for row in rows {
        insert(client, row, outbox).await?;
    }
    client.commit_transaction().await?;
    Ok(Written::Committed)
}

// Transaction scope, so the lock goes with the commit or the rollback, as pg_advisory_xact_lock
// goes in the PostgreSQL adapter. The head is read after the lock is granted, in the same round
// trip: uniqueness alone would accept a version past the head and leave a hole in the stream.
async fn lock_and_read_head(client: &mut Client, stream: &StreamId) -> Result<i64, SqlError> {
    let rows = client
        .query(
            "DECLARE @result int; \
             EXEC @result = sp_getapplock @Resource = @P1, @LockMode = 'Exclusive', \
                 @LockOwner = 'Transaction', @LockTimeout = -1; \
             SELECT @result, COALESCE(MAX(stream_version), 0) \
             FROM event_store.events \
             WHERE stream_id = CONVERT(VARCHAR(8000), @P2 COLLATE Latin1_General_100_CI_AS_SC_UTF8)",
            &[&APPEND_LOCK_RESOURCE, &stream.as_str()],
        )
        .await?
        .into_first_result()
        .await?;
    let row = only_row(rows)?;
    // 0 is granted at once and 1 after waiting. Anything else means the lock was not taken, and
    // appending without it would break the commit-order invariant.
    let result = column::<i32>(&row, 0)?;
    if !matches!(result, 0 | 1) {
        return Err(SqlError::Lock {
            resource: APPEND_LOCK_RESOURCE,
            result,
        });
    }
    Ok(i64::from(column::<i32>(&row, 1)?))
}

/// One event in the column types the schema stores, its JSON in the text C# writes.
struct EventRow<'a> {
    event: &'a NewEvent,
    stream_version: i32,
    event_version: i16,
    payload: String,
    metadata: String,
    occurred_utc: DateTime<FixedOffset>,
}

impl<'a> EventRow<'a> {
    // validate_append has already bounded both versions; the conversions restate that bound at
    // the point the narrower column type needs it.
    fn from_new(index: usize, event: &'a NewEvent) -> Result<Self, AppendError> {
        let metadata = serde_json::to_string(&event.metadata)
            .map_err(|error| AppendError::Storage(Box::new(error)))?;
        Ok(Self {
            event,
            stream_version: i32::try_from(event.stream_version)
                .map_err(|_| InvalidAppend::VersionOverflow { index })?,
            event_version: i16::try_from(event.event_version)
                .map_err(|_| InvalidAppend::SchemaVersionOutOfRange { index })?,
            // SQL Server keeps the text it is sent, so the text must be the text C# sends.
            payload: as_system_text_json(&event.payload),
            metadata: as_system_text_json(&metadata),
            occurred_utc: offset(event.occurred_utc),
        })
    }
}

// The outbox row commits with the event row or not at all (Chapter 8, the outbox pattern). It
// carries the global position OUTPUT hands back, so a relay orders by the log itself. OUTPUT
// without INTO fails on a table with a trigger, which is why the schema forbids triggers on the
// events table.
async fn insert(client: &mut Client, row: &EventRow<'_>, outbox: Outbox) -> Result<(), SqlError> {
    let event = row.event;
    let inserted = client
        .query(
            "INSERT INTO event_store.events \
                 (stream_id, stream_version, event_id, event_type, event_version, payload, \
                  metadata, occurred_utc) \
             OUTPUT INSERTED.global_position \
             VALUES (@P1, @P2, @P3, @P4, @P5, @P6, @P7, @P8)",
            &[
                &event.stream_id.as_str(),
                &row.stream_version,
                &event.event_id,
                &event.event_type.as_str(),
                &row.event_version,
                &row.payload.as_str(),
                &row.metadata.as_str(),
                &row.occurred_utc,
            ],
        )
        .await?
        .into_first_result()
        .await?;
    let global_position = column::<i64>(&only_row(inserted)?, 0)?;
    if outbox == Outbox::Skip {
        return Ok(());
    }

    client
        .execute(
            "INSERT INTO event_store.outbox \
                 (event_id, event_type, event_version, payload, metadata, occurred_utc, \
                  global_position) \
             VALUES (@P1, @P2, @P3, @P4, @P5, @P6, @P7)",
            &[
                &event.event_id,
                &event.event_type.as_str(),
                &row.event_version,
                &row.payload.as_str(),
                &row.metadata.as_str(),
                &row.occurred_utc,
                &global_position,
            ],
        )
        .await?;
    Ok(())
}

// The append lock makes the head check authoritative, so the version constraint only fires for
// a writer that skipped the lock. It still means the same thing: someone else wrote that version.
// SQL Server names the constraint only in the message, so the match is on the quoted name, which
// no key value in the message can hold: stream ids and event ids carry no quote.
fn translate(error: SqlError, stream: &StreamId, expected_version: u32) -> AppendError {
    if let SqlError::Statement(tiberius::error::Error::Server(token)) = &error
        && matches!(token.code(), 2627 | 2601)
    {
        let message = token.message();
        if message.contains("'uq_events_stream_version'") {
            return AppendError::Concurrency {
                stream: stream.clone(),
                expected_version,
            };
        }
        if message.contains("'uq_events_event_id'") || message.contains("'uq_outbox_event_id'") {
            return AppendError::DuplicateEventId {
                stream: stream.clone(),
            };
        }
    }
    storage(error)
}

fn storage(error: SqlError) -> AppendError {
    AppendError::Storage(Box::new(error))
}

fn recorded(row: &Row) -> Result<RecordedEvent, ReadError> {
    let column_failed = |error: SqlError| ReadError::Storage(Box::new(error));
    let global_position = column::<i64>(row, 0).map_err(column_failed)?;
    let malformed = |reason: String| ReadError::MalformedRow {
        global_position,
        reason,
    };

    let stream_id = column::<&str>(row, 1).map_err(column_failed)?;
    let stream_version = column::<i32>(row, 2).map_err(column_failed)?;
    let event_id = column::<Uuid>(row, 3).map_err(column_failed)?;
    let event_type = column::<&str>(row, 4).map_err(column_failed)?;
    let event_version = column::<i16>(row, 5).map_err(column_failed)?;
    let payload = column::<&str>(row, 6).map_err(column_failed)?;
    let metadata = column::<&str>(row, 7).map_err(column_failed)?;
    let occurred_utc = instant(row, 8).map_err(column_failed)?;

    Ok(RecordedEvent {
        global_position,
        stream_id: StreamId::parse(stream_id).map_err(|error| malformed(error.to_string()))?,
        stream_version: u32::try_from(stream_version)
            .map_err(|_| malformed(format!("stream version {stream_version} is negative")))?,
        event_id,
        event_type: event_type.to_owned(),
        event_version: u16::try_from(event_version)
            .map_err(|_| malformed(format!("schema version {event_version} is negative")))?,
        payload: payload.to_owned(),
        metadata: serde_json::from_str::<EventMetadata>(metadata)
            .map_err(|error| malformed(format!("metadata does not read: {error}")))?,
        occurred_utc,
    })
}
