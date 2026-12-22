//! The projection contract. Pattern from Chapter 13.

use std::fmt;

use kernel::{CodecError, RecordedEvent, RelayedEvent, TenantId, Timestamp};

/// The events one projection handles: a closed enum over events from the aggregates it reads.
pub trait ProjectedEvent: Sized + Send + Sync + fmt::Debug {
    /// The storage names of the events the projection handles. Every other event passes it by.
    const EVENT_TYPES: &'static [&'static str];

    /// The schema version a handled event is written at today, or `None` for an event the
    /// projection does not handle.
    fn current_version(event_type: &str) -> Option<u16>;

    /// Reads a handled event through the codec of the aggregate that recorded it, so an older
    /// stored shape arrives upcast and the projection keeps no copy of the shape to drift from.
    fn from_event(event_type: &str, version: u16, payload: &str) -> Result<Self, CodecError>;

    /// The event's storage name.
    fn event_type(&self) -> &'static str;
}

/// Where and for whom an event was recorded: everything a projection reads besides the event.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Delivery {
    /// The event's place in the log. The checkpoint is compared against it.
    pub global_position: i64,
    /// The tenant whose rows the change touches.
    pub tenant: TenantId,
    /// When the event occurred, from its metadata. It is system time, the instant a row's
    /// `last_updated_utc` records; an instant in the payload is business time.
    pub occurred_utc: Timestamp,
}

/// A stored event as a projection reads it, from the log or from the outbox.
#[derive(Clone, Copy, Debug)]
pub struct StoredEvent<'a> {
    pub delivery: Delivery,
    pub event_type: &'a str,
    pub event_version: u16,
    pub payload: &'a str,
}

impl<'a> From<&'a RecordedEvent> for StoredEvent<'a> {
    fn from(event: &'a RecordedEvent) -> Self {
        Self {
            delivery: Delivery {
                global_position: event.global_position,
                tenant: event.metadata.tenant,
                occurred_utc: event.metadata.occurred_utc,
            },
            event_type: &event.event_type,
            event_version: event.event_version,
            payload: &event.payload,
        }
    }
}

impl<'a> From<&'a RelayedEvent> for StoredEvent<'a> {
    fn from(event: &'a RelayedEvent) -> Self {
        Self {
            delivery: Delivery {
                global_position: event.global_position,
                tenant: event.metadata.tenant,
                occurred_utc: event.metadata.occurred_utc,
            },
            event_type: &event.event_type,
            event_version: event.event_version,
            payload: &event.payload,
        }
    }
}

/// A read model's projection: the change each handled event makes (ADR 0007).
///
/// `project` is pure. It reads the event and its delivery and returns exactly one change, the C#
/// rule of one logical change per event. It never reads the tables, the checkpoint or a clock:
/// the store applies the change under the checkpoint rule, and a change that depends on a row,
/// such as a return that finds its order through a shipment, says so and lets the store look.
pub trait Projection: Send + Sync + 'static {
    /// The checkpoint's name. It is the C# projection's name, so a C# host and a Rust host
    /// sharing a database share one checkpoint per read model and never apply an event twice.
    const NAME: &'static str;

    type Event: ProjectedEvent;

    /// One change to the read model's tables.
    type Change: fmt::Debug + PartialEq + Send + Sync;

    fn project(event: Self::Event, delivery: &Delivery) -> Self::Change;
}
