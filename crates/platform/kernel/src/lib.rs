//! The platform kernel: the types every bounded context and every adapter agree on.
//!
//! Nothing in this crate performs I/O. Domain crates depend on it for the aggregate and codec
//! contracts; adapters depend on it for the event store port. These are the concepts the C#
//! reference implementation declares in `Domain.Abstractions`, reshaped for Rust: the envelope
//! and metadata from Chapter 8, the aggregate from Chapters 7 and 9, the codec seam from
//! Chapter 11.

pub mod aggregate;
pub mod codec;
pub mod ids;
pub mod metadata;
pub mod record;
pub mod store;
pub mod time;

pub use aggregate::{Aggregate, Command, DecisionContext, DomainError, UnexpectedEvent};
pub use codec::{CodecError, EventCodec, EventPayload};
pub use ids::{IdError, StreamId, StreamPrefix, TenantId};
pub use metadata::EventMetadata;
pub use record::{NewEvent, RecordedEvent};
pub use store::{AppendError, BoxError, EventStore, InvalidAppend, ReadError, validate_append};
pub use time::{Clock, SystemClock, Timestamp, TimestampError};
