//! The stored shape of an event, before and after the store assigns its global position.
//! Pattern from Chapter 8: the envelope.

use uuid::Uuid;

use crate::ids::StreamId;
use crate::metadata::EventMetadata;
use crate::time::Timestamp;

/// An event on its way into the store. It carries everything the store persists except the
/// global position, which only the store can assign. The payload is already encoded: the store
/// moves JSON and never needs to know a domain type.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NewEvent {
    pub stream_id: StreamId,
    pub stream_version: u32,
    pub event_id: Uuid,
    pub event_type: String,
    pub event_version: u16,
    pub payload: String,
    pub metadata: EventMetadata,
    pub occurred_utc: Timestamp,
}

/// An event as the store holds it, with the position the store assigned at commit.
///
/// Global positions rise in commit order (the C# reference's ADR 0044), so a reader tailing the
/// log can treat any gap it observes as permanent.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecordedEvent {
    pub global_position: i64,
    pub stream_id: StreamId,
    pub stream_version: u32,
    pub event_id: Uuid,
    pub event_type: String,
    pub event_version: u16,
    pub payload: String,
    pub metadata: EventMetadata,
    pub occurred_utc: Timestamp,
}

impl RecordedEvent {
    pub fn recorded(event: NewEvent, global_position: i64) -> Self {
        Self {
            global_position,
            stream_id: event.stream_id,
            stream_version: event.stream_version,
            event_id: event.event_id,
            event_type: event.event_type,
            event_version: event.event_version,
            payload: event.payload,
            metadata: event.metadata,
            occurred_utc: event.occurred_utc,
        }
    }
}

/// An appended event as the outbox relays it to its consumers: the read models, then the
/// workflows. The outbox keeps neither the stream nor the version, because no consumer needs
/// them; the event's id and tenant travel in its metadata.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RelayedEvent {
    pub global_position: i64,
    pub event_type: String,
    pub event_version: u16,
    pub payload: String,
    pub metadata: EventMetadata,
    pub occurred_utc: Timestamp,
}

impl From<RecordedEvent> for RelayedEvent {
    fn from(event: RecordedEvent) -> Self {
        Self {
            global_position: event.global_position,
            event_type: event.event_type,
            event_version: event.event_version,
            payload: event.payload,
            metadata: event.metadata,
            occurred_utc: event.occurred_utc,
        }
    }
}
