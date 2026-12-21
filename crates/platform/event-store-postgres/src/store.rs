//! Hand-rolled SQL over sqlx, the same statements the C# `PostgresEventStore` runs.

use chrono::{DateTime, Utc};
use kernel::{
    AppendError, EventMetadata, EventStore, InvalidAppend, NewEvent, ReadError, RecordedEvent,
    StreamId, Timestamp, validate_append,
};
use sqlx::Row;
use sqlx::postgres::{PgConnection, PgPool, PgRow};
use uuid::Uuid;

/// The `pg_advisory_xact_lock` key every append takes, in both implementations. The eight bytes
/// spell ASCII "ESRCQ_AP". Holding it across the head check and the inserts makes global
/// positions rise in commit order (the C# reference's ADR 0044), so a reader that sees a gap
/// knows nothing will ever fill it.
pub const APPEND_LOCK_KEY: i64 = 0x4553_5243_515F_4150;

#[derive(Clone, Debug)]
pub struct PostgresEventStore {
    pool: PgPool,
}

impl PostgresEventStore {
    /// The pool must point at a database the migration runner has brought up to date.
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }
}

impl EventStore for PostgresEventStore {
    async fn append(
        &self,
        stream: &StreamId,
        expected_version: u32,
        events: &[NewEvent],
    ) -> Result<(), AppendError> {
        validate_append(stream, expected_version, events)?;
        if events.is_empty() {
            return Ok(());
        }

        // Dropping the transaction without committing rolls it back, which also releases the
        // lock; a cancelled append therefore lands whole or not at all.
        let mut transaction = self.pool.begin().await.map_err(storage)?;
        let head = lock_and_read_head(&mut transaction, stream)
            .await
            .map_err(storage)?;
        if head != i64::from(expected_version) {
            return Err(AppendError::Concurrency {
                stream: stream.clone(),
                expected_version,
            });
        }
        for (index, event) in events.iter().enumerate() {
            let row = EventRow::from_new(index, event)?;
            insert(&mut transaction, &row)
                .await
                .map_err(|error| translate(error, stream, expected_version))?;
        }
        transaction.commit().await.map_err(storage)
    }

    async fn read_stream(
        &self,
        stream: &StreamId,
        after_version: u32,
    ) -> Result<Vec<RecordedEvent>, ReadError> {
        let rows = sqlx::query(
            "SELECT global_position, stream_id, stream_version, event_id, event_type, \
                    event_version, payload::text AS payload, metadata::text AS metadata, \
                    occurred_utc \
             FROM event_store.events \
             WHERE stream_id = $1 AND stream_version > $2 \
             ORDER BY stream_version",
        )
        .bind(stream.as_str())
        .bind(i64::from(after_version))
        .fetch_all(&self.pool)
        .await
        .map_err(|error| ReadError::Storage(Box::new(error)))?;
        rows.iter().map(recorded).collect()
    }

    async fn read_all(
        &self,
        after_position: i64,
        max_count: u32,
    ) -> Result<Vec<RecordedEvent>, ReadError> {
        let rows = sqlx::query(
            "SELECT global_position, stream_id, stream_version, event_id, event_type, \
                    event_version, payload::text AS payload, metadata::text AS metadata, \
                    occurred_utc \
             FROM event_store.events \
             WHERE global_position > $1 AND stream_id NOT LIKE 'pm-%' \
             ORDER BY global_position \
             LIMIT $2",
        )
        .bind(after_position)
        .bind(i64::from(max_count))
        .fetch_all(&self.pool)
        .await
        .map_err(|error| ReadError::Storage(Box::new(error)))?;
        rows.iter().map(recorded).collect()
    }
}

async fn lock_and_read_head(
    connection: &mut PgConnection,
    stream: &StreamId,
) -> Result<i64, sqlx::Error> {
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(APPEND_LOCK_KEY)
        .execute(&mut *connection)
        .await?;
    let head: i32 = sqlx::query_scalar(
        "SELECT COALESCE(MAX(stream_version), 0) FROM event_store.events WHERE stream_id = $1",
    )
    .bind(stream.as_str())
    .fetch_one(&mut *connection)
    .await?;
    Ok(i64::from(head))
}

/// One event in the column types the schema stores.
struct EventRow<'a> {
    event: &'a NewEvent,
    stream_version: i32,
    event_version: i16,
    metadata: String,
}

impl<'a> EventRow<'a> {
    // validate_append has already bounded both versions; the conversions restate that bound at
    // the point the narrower column type needs it.
    fn from_new(index: usize, event: &'a NewEvent) -> Result<Self, AppendError> {
        Ok(Self {
            event,
            stream_version: i32::try_from(event.stream_version)
                .map_err(|_| InvalidAppend::VersionOverflow { index })?,
            event_version: i16::try_from(event.event_version)
                .map_err(|_| InvalidAppend::SchemaVersionOutOfRange { index })?,
            metadata: serde_json::to_string(&event.metadata)
                .map_err(|error| AppendError::Storage(Box::new(error)))?,
        })
    }
}

// The outbox row commits with the event row or not at all (Chapter 8, the outbox pattern). It
// carries the global position RETURNING hands back, so a relay can order by the log itself.
async fn insert(connection: &mut PgConnection, row: &EventRow<'_>) -> Result<(), sqlx::Error> {
    let event = row.event;
    let occurred_utc = event.occurred_utc.as_datetime();
    let global_position: i64 = sqlx::query_scalar(
        "INSERT INTO event_store.events \
             (stream_id, stream_version, event_id, event_type, event_version, payload, \
              metadata, occurred_utc) \
         VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7::jsonb, $8) \
         RETURNING global_position",
    )
    .bind(event.stream_id.as_str())
    .bind(row.stream_version)
    .bind(event.event_id)
    .bind(&event.event_type)
    .bind(row.event_version)
    .bind(&event.payload)
    .bind(&row.metadata)
    .bind(occurred_utc)
    .fetch_one(&mut *connection)
    .await?;

    sqlx::query(
        "INSERT INTO event_store.outbox \
             (event_id, event_type, event_version, payload, metadata, occurred_utc, \
              global_position) \
         VALUES ($1, $2, $3, $4::jsonb, $5::jsonb, $6, $7)",
    )
    .bind(event.event_id)
    .bind(&event.event_type)
    .bind(row.event_version)
    .bind(&event.payload)
    .bind(&row.metadata)
    .bind(occurred_utc)
    .bind(global_position)
    .execute(&mut *connection)
    .await?;
    Ok(())
}

// The append lock makes the head check authoritative, so the version constraint only fires for
// a writer that skipped the lock. It still means the same thing: someone else wrote that version.
fn translate(error: sqlx::Error, stream: &StreamId, expected_version: u32) -> AppendError {
    if let sqlx::Error::Database(database) = &error
        && database.is_unique_violation()
    {
        match database.constraint() {
            Some("uq_events_stream_version") => {
                return AppendError::Concurrency {
                    stream: stream.clone(),
                    expected_version,
                };
            }
            Some("uq_events_event_id" | "uq_outbox_event_id") => {
                return AppendError::DuplicateEventId {
                    stream: stream.clone(),
                };
            }
            _ => {}
        }
    }
    storage(error)
}

fn storage(error: sqlx::Error) -> AppendError {
    AppendError::Storage(Box::new(error))
}

fn recorded(row: &PgRow) -> Result<RecordedEvent, ReadError> {
    let column = |error: sqlx::Error| ReadError::Storage(Box::new(error));
    let global_position: i64 = row.try_get("global_position").map_err(column)?;
    let malformed = |reason: String| ReadError::MalformedRow {
        global_position,
        reason,
    };

    let stream_id: String = row.try_get("stream_id").map_err(column)?;
    let stream_version: i32 = row.try_get("stream_version").map_err(column)?;
    let event_id: Uuid = row.try_get("event_id").map_err(column)?;
    let event_type: String = row.try_get("event_type").map_err(column)?;
    let event_version: i16 = row.try_get("event_version").map_err(column)?;
    let payload: String = row.try_get("payload").map_err(column)?;
    let metadata: String = row.try_get("metadata").map_err(column)?;
    let occurred_utc: DateTime<Utc> = row.try_get("occurred_utc").map_err(column)?;

    Ok(RecordedEvent {
        global_position,
        stream_id: StreamId::parse(&stream_id).map_err(|error| malformed(error.to_string()))?,
        stream_version: u32::try_from(stream_version)
            .map_err(|_| malformed(format!("stream version {stream_version} is negative")))?,
        event_id,
        event_type,
        event_version: u16::try_from(event_version)
            .map_err(|_| malformed(format!("schema version {event_version} is negative")))?,
        payload,
        metadata: serde_json::from_str::<EventMetadata>(&metadata)
            .map_err(|error| malformed(format!("metadata does not read: {error}")))?,
        occurred_utc: Timestamp::from_datetime(occurred_utc),
    })
}
