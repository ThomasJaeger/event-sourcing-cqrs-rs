//! The event store port and the validation every adapter runs before it writes. Pattern from
//! Chapter 8.

use std::future::Future;

use serde::de::IgnoredAny;

use crate::ids::StreamId;
use crate::record::{NewEvent, RecordedEvent};

/// A boxed error from an adapter's driver, kept as the source of a store error.
pub type BoxError = Box<dyn std::error::Error + Send + Sync + 'static>;

/// An error and every source under it, outermost first, for a record an operator reads, such as
/// the last error of a delivery that keeps failing.
///
/// A source its wrapper already printed is said once. sqlx's errors and `std::io::Error` print
/// their source in their own message, so the chain under them would otherwise repeat it.
pub fn error_chain(error: &(dyn std::error::Error + 'static)) -> String {
    let mut text = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        let message = cause.to_string();
        let printed = text == message
            || text
                .strip_suffix(message.as_str())
                .is_some_and(|before| before.ends_with(": "));
        if !printed {
            text.push_str(": ");
            text.push_str(&message);
        }
        source = cause.source();
    }
    text
}

/// The event store port. Four engines implement it in the C# reference; this port keeps the
/// same contract, which `event-store-contract` pins for every Rust adapter.
///
/// Every future is `Send`, so a host can drive the store from any task. Dropping an `append`
/// future before it resolves leaves the store either with the whole batch or with none of it;
/// the caller just cannot tell which, exactly as with a lost network reply.
pub trait EventStore: Send + Sync {
    /// Appends a batch to one stream. The batch is contiguous from `expected_version + 1`, and
    /// `expected_version` must equal the stream's current head (zero for a new stream), or the
    /// append fails with [`AppendError::Concurrency`]. A failure writes no prefix of the batch.
    /// An empty batch is a no-op.
    fn append(
        &self,
        stream: &StreamId,
        expected_version: u32,
        events: &[NewEvent],
    ) -> impl Future<Output = Result<(), AppendError>> + Send;

    /// Reads one stream in version order, starting after `after_version` (zero reads it all).
    fn read_stream(
        &self,
        stream: &StreamId,
        after_version: u32,
    ) -> impl Future<Output = Result<Vec<RecordedEvent>, ReadError>> + Send;

    /// Reads at most the first `max_count` events of one stream in version order, and whether
    /// the stream holds more. A reader that must not load an unbounded stream reads this
    /// instead, as C#'s order history reads its `IBoundedEventStreamReader`. The event past the
    /// window is counted, never read, so a malformed row there cannot fail the window.
    fn read_stream_window(
        &self,
        stream: &StreamId,
        max_count: u32,
    ) -> impl Future<Output = Result<StreamWindow, ReadError>> + Send;

    /// Reads up to `max_count` events across all aggregate streams in global position order,
    /// starting after `after_position`. Process-manager streams are excluded: projections derive
    /// workflow state from aggregate events, never from coordination state.
    fn read_all(
        &self,
        after_position: i64,
        max_count: u32,
    ) -> impl Future<Output = Result<Vec<RecordedEvent>, ReadError>> + Send;

    /// Appends a batch to one process manager's stream under the same rules as [`append`], into
    /// the same log, but writes no outbox row: a workflow's own events are coordination state
    /// that nothing outside the workflow consumes (the C# reference's ADR 0013). The stream must
    /// carry the `pm-` prefix.
    ///
    /// [`append`]: EventStore::append
    fn append_process_manager_events(
        &self,
        stream: &StreamId,
        expected_version: u32,
        events: &[NewEvent],
    ) -> impl Future<Output = Result<(), AppendError>> + Send;

    /// Reads one process manager's stream in version order, starting after `after_version`. The
    /// stream must carry the `pm-` prefix, so a workflow never replays an aggregate's history as
    /// its own.
    fn read_process_manager_stream(
        &self,
        stream: &StreamId,
        after_version: u32,
    ) -> impl Future<Output = Result<Vec<RecordedEvent>, ReadError>> + Send;
}

/// A borrowed store is the store. A service owns its adapters and lends them to the handler and
/// the repository it builds for each command, so one store serves both.
impl<T: EventStore> EventStore for &T {
    fn append(
        &self,
        stream: &StreamId,
        expected_version: u32,
        events: &[NewEvent],
    ) -> impl Future<Output = Result<(), AppendError>> + Send {
        T::append(self, stream, expected_version, events)
    }

    fn read_stream(
        &self,
        stream: &StreamId,
        after_version: u32,
    ) -> impl Future<Output = Result<Vec<RecordedEvent>, ReadError>> + Send {
        T::read_stream(self, stream, after_version)
    }

    fn read_stream_window(
        &self,
        stream: &StreamId,
        max_count: u32,
    ) -> impl Future<Output = Result<StreamWindow, ReadError>> + Send {
        T::read_stream_window(self, stream, max_count)
    }

    fn read_all(
        &self,
        after_position: i64,
        max_count: u32,
    ) -> impl Future<Output = Result<Vec<RecordedEvent>, ReadError>> + Send {
        T::read_all(self, after_position, max_count)
    }

    fn append_process_manager_events(
        &self,
        stream: &StreamId,
        expected_version: u32,
        events: &[NewEvent],
    ) -> impl Future<Output = Result<(), AppendError>> + Send {
        T::append_process_manager_events(self, stream, expected_version, events)
    }

    fn read_process_manager_stream(
        &self,
        stream: &StreamId,
        after_version: u32,
    ) -> impl Future<Output = Result<Vec<RecordedEvent>, ReadError>> + Send {
        T::read_process_manager_stream(self, stream, after_version)
    }
}

/// The first events of a stream, as [`EventStore::read_stream_window`] reads them.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StreamWindow {
    /// The stream's first events in version order, at most the requested count.
    pub events: Vec<RecordedEvent>,
    /// The stream holds at least one event past the window.
    pub has_more: bool,
}

/// Why an append was refused or failed.
#[derive(Debug, thiserror::Error)]
pub enum AppendError {
    #[error("Concurrency conflict on stream {stream} at expected version {expected_version}.")]
    Concurrency {
        stream: StreamId,
        expected_version: u32,
    },
    /// An event id in the batch is already stored, or appears twice in it. Event ids are minted
    /// fresh for every event, so this is a defect in the writer, never a race to retry.
    #[error("an event appended to stream {stream} reuses an event id the store already holds")]
    DuplicateEventId { stream: StreamId },
    #[error(transparent)]
    Invalid(#[from] InvalidAppend),
    #[error("the event store failed during an append")]
    Storage(#[source] BoxError),
}

/// Why a read failed.
#[derive(Debug, thiserror::Error)]
pub enum ReadError {
    #[error("stream {stream} is not a process-manager stream")]
    NotAProcessManagerStream { stream: StreamId },
    #[error("the event store failed during a read")]
    Storage(#[source] BoxError),
    /// Every append gives out the next version, so the row was lost or has yet to be seen.
    #[error("stream {stream} holds no event at version {version} and holds later ones")]
    MissingVersion { stream: StreamId, version: u32 },
    #[error("stored event at global position {global_position} is malformed: {reason}")]
    MalformedRow {
        global_position: i64,
        reason: String,
    },
}

/// A stream read from its start, when its versions run from one without a gap. Whatever decides on
/// a stream's state reads it through this: a state that never saw an event would otherwise pass for
/// the stream's head, and the next append would land on it.
pub fn whole_stream(
    stream: &StreamId,
    events: Vec<RecordedEvent>,
) -> Result<Vec<RecordedEvent>, ReadError> {
    match (1..)
        .zip(&events)
        .find(|(version, event)| event.stream_version != *version)
    {
        Some((version, _)) => Err(ReadError::MissingVersion {
            stream: stream.clone(),
            version,
        }),
        None => Ok(events),
    }
}

/// A malformed append request, refused before anything is written.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum InvalidAppend {
    #[error("stream {stream} is a process-manager stream; aggregate appends cannot target it")]
    ProcessManagerStream { stream: StreamId },
    #[error("stream {stream} is not a process-manager stream; process-manager appends need one")]
    NotAProcessManagerStream { stream: StreamId },
    #[error("event {index} must target stream {stream} at version {required_version}")]
    NotContiguous {
        index: usize,
        stream: StreamId,
        required_version: u64,
    },
    #[error("event {index} would exceed the largest stream version the schema stores")]
    VersionOverflow { index: usize },
    #[error("event {index} requires a non-empty event id")]
    MissingEventId { index: usize },
    #[error("event {index} must have a schema version from 1 to {max}", max = i16::MAX)]
    SchemaVersionOutOfRange { index: usize },
    #[error("event {index} payload must be a JSON object")]
    PayloadNotAnObject { index: usize },
    #[error("event {index} must occur on a whole microsecond, the precision every store keeps")]
    SubMicrosecondTimestamp { index: usize },
    #[error("event {index} metadata must match the stream tenant and event id")]
    MetadataMismatch { index: usize },
}

/// Validates a whole append request before an adapter writes any of it. Every adapter calls this
/// first, so a malformed batch fails identically on every engine and never writes a prefix. Each
/// engine still checks `expected_version` against its own durable head.
pub fn validate_append(
    stream: &StreamId,
    expected_version: u32,
    events: &[NewEvent],
) -> Result<(), InvalidAppend> {
    if stream.is_process_manager() {
        return Err(InvalidAppend::ProcessManagerStream {
            stream: stream.clone(),
        });
    }
    validate_events(stream, expected_version, events)
}

/// The process-manager twin of [`validate_append`]: the stream must carry the `pm-` prefix, and
/// every event obeys the same rules an aggregate's does.
pub fn validate_process_manager_append(
    stream: &StreamId,
    expected_version: u32,
    events: &[NewEvent],
) -> Result<(), InvalidAppend> {
    if !stream.is_process_manager() {
        return Err(InvalidAppend::NotAProcessManagerStream {
            stream: stream.clone(),
        });
    }
    validate_events(stream, expected_version, events)
}

fn validate_events(
    stream: &StreamId,
    expected_version: u32,
    events: &[NewEvent],
) -> Result<(), InvalidAppend> {
    for (index, event) in events.iter().enumerate() {
        let required_version = u64::from(expected_version) + index as u64 + 1;
        // Both relational schemas store stream_version as a 32-bit signed integer.
        if required_version > i32::MAX as u64 {
            return Err(InvalidAppend::VersionOverflow { index });
        }
        if event.stream_id != *stream || u64::from(event.stream_version) != required_version {
            return Err(InvalidAppend::NotContiguous {
                index,
                stream: stream.clone(),
                required_version,
            });
        }
        if event.event_id.is_nil() {
            return Err(InvalidAppend::MissingEventId { index });
        }
        // Both relational schemas store event_version as SMALLINT.
        if event.event_version == 0 || event.event_version > i16::MAX as u16 {
            return Err(InvalidAppend::SchemaVersionOutOfRange { index });
        }
        if !is_json_object(&event.payload) {
            return Err(InvalidAppend::PayloadNotAnObject { index });
        }
        // PostgreSQL's TIMESTAMPTZ keeps microseconds and would truncate the rest without a
        // word, so the in-memory store would hand back a different instant than PostgreSQL.
        if event.occurred_utc != event.occurred_utc.truncated_to_micros() {
            return Err(InvalidAppend::SubMicrosecondTimestamp { index });
        }
        if event.metadata.tenant != stream.tenant() || event.metadata.event_id != event.event_id {
            return Err(InvalidAppend::MetadataMismatch { index });
        }
    }
    Ok(())
}

fn is_json_object(payload: &str) -> bool {
    payload.trim_start().starts_with('{') && serde_json::from_str::<IgnoredAny>(payload).is_ok()
}

#[cfg(test)]
mod tests {
    use uuid::Uuid;

    use super::*;
    use crate::ids::{StreamPrefix, TenantId};
    use crate::metadata::EventMetadata;
    use crate::time::Timestamp;

    const ORDER: StreamPrefix = StreamPrefix::aggregate("order");
    const RETURNS: StreamPrefix = StreamPrefix::process_manager("pm-return");

    /// An error whose message is fixed text, with the rest of the chain under it.
    #[derive(Debug)]
    struct Link {
        message: &'static str,
        source: Option<Box<Link>>,
    }

    impl std::fmt::Display for Link {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(self.message)
        }
    }

    impl std::error::Error for Link {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
            self.source
                .as_deref()
                .map(|source| source as &(dyn std::error::Error + 'static))
        }
    }

    /// The messages outermost first, each the source of the one before it.
    fn chain(messages: &[&'static str]) -> Link {
        let (innermost, outer) = messages.split_last().unwrap();
        outer.iter().rev().fold(
            Link {
                message: innermost,
                source: None,
            },
            |source, message| Link {
                message,
                source: Some(Box::new(source)),
            },
        )
    }

    #[test]
    fn an_error_chain_joins_every_message_outermost_first() {
        let error = chain(&["the delivery failed", "the append failed", "disk full"]);

        assert_eq!(
            error_chain(&error),
            "the delivery failed: the append failed: disk full"
        );
    }

    #[test]
    fn a_source_its_wrapper_already_printed_is_said_once() {
        // sqlx's error prints the I/O error under it, which prints the TLS error under it.
        let error = chain(&[
            "could not connect to PostgreSQL",
            "error communicating with database: invalid peer certificate: UnknownIssuer",
            "invalid peer certificate: UnknownIssuer",
            "invalid peer certificate: UnknownIssuer",
        ]);

        assert_eq!(
            error_chain(&error),
            "could not connect to PostgreSQL: error communicating with database: invalid peer \
             certificate: UnknownIssuer"
        );
    }

    #[test]
    fn a_source_that_only_ends_its_wrapper_s_words_is_still_said() {
        let error = chain(&["attempt 3 failed", "failed"]);

        assert_eq!(error_chain(&error), "attempt 3 failed: failed");
    }

    fn stream() -> StreamId {
        StreamId::new(ORDER, TenantId::DEFAULT, Uuid::from_u128(1))
    }

    fn event(stream: &StreamId, version: u32) -> NewEvent {
        let event_id = Uuid::from_u128(1000 + u128::from(version));
        let occurred_utc = Timestamp::parse("2026-03-14T09:30:05Z").unwrap();
        NewEvent {
            stream_id: stream.clone(),
            stream_version: version,
            event_id,
            event_type: "OrderPlaced".to_owned(),
            event_version: 1,
            payload: "{}".to_owned(),
            metadata: EventMetadata {
                event_id,
                correlation_id: Uuid::from_u128(2),
                causation_id: Uuid::from_u128(3),
                actor_id: Uuid::from_u128(4),
                source: "Api".to_owned(),
                occurred_utc,
                tenant: stream.tenant(),
                idempotency_key: None,
                command_fingerprint: None,
            },
            occurred_utc,
        }
    }

    #[test]
    fn a_contiguous_batch_is_valid() {
        let stream = stream();
        assert_eq!(
            validate_append(&stream, 2, &[event(&stream, 3), event(&stream, 4)]),
            Ok(())
        );
    }

    #[test]
    fn a_gap_in_versions_is_rejected_at_its_index() {
        let stream = stream();
        let result = validate_append(&stream, 2, &[event(&stream, 3), event(&stream, 5)]);
        assert!(matches!(
            result,
            Err(InvalidAppend::NotContiguous { index: 1, .. })
        ));
    }

    #[test]
    fn an_event_for_another_stream_is_rejected() {
        let stream = stream();
        let other = StreamId::new(ORDER, TenantId::DEFAULT, Uuid::from_u128(2));
        let result = validate_append(&stream, 0, &[event(&other, 1)]);
        assert!(matches!(
            result,
            Err(InvalidAppend::NotContiguous { index: 0, .. })
        ));
    }

    #[test]
    fn a_process_manager_stream_is_rejected() {
        let stream = StreamId::new(RETURNS, TenantId::DEFAULT, Uuid::from_u128(1));
        let result = validate_append(&stream, 0, &[event(&stream, 1)]);
        assert!(matches!(
            result,
            Err(InvalidAppend::ProcessManagerStream { .. })
        ));
    }

    #[test]
    fn a_process_manager_append_takes_a_process_manager_stream() {
        let stream = StreamId::new(RETURNS, TenantId::DEFAULT, Uuid::from_u128(1));
        assert_eq!(
            validate_process_manager_append(&stream, 0, &[event(&stream, 1)]),
            Ok(())
        );
    }

    #[test]
    fn a_process_manager_append_refuses_an_aggregate_stream() {
        let stream = stream();
        let result = validate_process_manager_append(&stream, 0, &[event(&stream, 1)]);
        assert!(matches!(
            result,
            Err(InvalidAppend::NotAProcessManagerStream { .. })
        ));
    }

    #[test]
    fn a_process_manager_append_checks_every_event_as_an_aggregate_append_does() {
        let stream = StreamId::new(RETURNS, TenantId::DEFAULT, Uuid::from_u128(1));
        let result = validate_process_manager_append(&stream, 0, &[event(&stream, 2)]);
        assert!(matches!(
            result,
            Err(InvalidAppend::NotContiguous { index: 0, .. })
        ));
    }

    #[test]
    fn metadata_from_another_tenant_is_rejected() {
        let stream = stream();
        let mut foreign = event(&stream, 1);
        foreign.metadata.tenant = TenantId::new(Uuid::from_u128(77)).unwrap();
        let result = validate_append(&stream, 0, &[foreign]);
        assert!(matches!(
            result,
            Err(InvalidAppend::MetadataMismatch { index: 0 })
        ));
    }

    #[test]
    fn metadata_naming_another_event_is_rejected() {
        let stream = stream();
        let mut mismatched = event(&stream, 1);
        mismatched.metadata.event_id = Uuid::from_u128(9);
        let result = validate_append(&stream, 0, &[mismatched]);
        assert!(matches!(
            result,
            Err(InvalidAppend::MetadataMismatch { index: 0 })
        ));
    }

    #[test]
    fn schema_versions_outside_the_smallint_range_are_rejected() {
        let stream = stream();
        for version in [0, 32768] {
            let mut bad = event(&stream, 1);
            bad.event_version = version;
            let result = validate_append(&stream, 0, &[bad]);
            assert!(matches!(
                result,
                Err(InvalidAppend::SchemaVersionOutOfRange { index: 0 })
            ));
        }
    }

    #[test]
    fn a_nil_event_id_is_rejected() {
        let stream = stream();
        let mut bad = event(&stream, 1);
        bad.event_id = Uuid::nil();
        bad.metadata.event_id = Uuid::nil();
        let result = validate_append(&stream, 0, &[bad]);
        assert!(matches!(
            result,
            Err(InvalidAppend::MissingEventId { index: 0 })
        ));
    }

    #[test]
    fn a_payload_that_is_not_a_json_object_is_rejected() {
        let stream = stream();
        for payload in ["", "[]", "42", "{\"open\":", "{} trailing"] {
            let mut bad = event(&stream, 1);
            bad.payload = payload.to_owned();
            let result = validate_append(&stream, 0, &[bad]);
            assert!(
                matches!(result, Err(InvalidAppend::PayloadNotAnObject { index: 0 })),
                "accepted {payload:?}"
            );
        }
    }

    #[test]
    fn a_timestamp_finer_than_a_microsecond_is_rejected() {
        let stream = stream();
        let mut bad = event(&stream, 1);
        bad.occurred_utc = Timestamp::parse("2026-03-14T09:30:05.1234567Z").unwrap();
        let result = validate_append(&stream, 0, &[bad]);
        assert!(matches!(
            result,
            Err(InvalidAppend::SubMicrosecondTimestamp { index: 0 })
        ));
    }

    #[test]
    fn a_version_past_the_int_range_is_rejected() {
        let stream = stream();
        let result = validate_append(&stream, i32::MAX as u32, &[event(&stream, 0)]);
        assert!(matches!(
            result,
            Err(InvalidAppend::VersionOverflow { index: 0 })
        ));
    }

    #[test]
    fn a_whole_stream_runs_from_version_one_without_a_gap() {
        let stream = stream();
        let recorded = |versions: &[u32]| -> Vec<RecordedEvent> {
            versions
                .iter()
                .map(|&version| {
                    let event = event(&stream, version);
                    RecordedEvent {
                        global_position: version.into(),
                        stream_id: event.stream_id,
                        stream_version: version,
                        event_id: event.event_id,
                        event_type: event.event_type,
                        event_version: event.event_version,
                        payload: event.payload,
                        metadata: event.metadata,
                        occurred_utc: event.occurred_utc,
                    }
                })
                .collect()
        };
        for versions in [&[][..], &[1], &[1, 2, 3]] {
            let events = recorded(versions);
            assert_eq!(whole_stream(&stream, events.clone()).unwrap(), events);
        }
        for (versions, missing) in [
            (&[2][..], 1),
            (&[1, 3], 2),
            (&[1, 2, 4], 3),
            (&[1, 1], 2),
            (&[2, 1], 1),
        ] {
            match whole_stream(&stream, recorded(versions)) {
                Err(ReadError::MissingVersion {
                    stream: of,
                    version,
                }) => {
                    assert_eq!((of, version), (stream.clone(), missing), "{versions:?}");
                }
                other => panic!("{versions:?}: {other:?}"),
            }
        }
    }
}
