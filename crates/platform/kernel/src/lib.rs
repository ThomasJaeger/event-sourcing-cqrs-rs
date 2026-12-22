//! The platform kernel: the types every bounded context and every adapter agree on.
//!
//! Nothing in this crate performs I/O. Domain crates depend on it for the aggregate and codec
//! contracts; adapters depend on it for the event store port. These are the concepts the C#
//! reference implementation declares in `Domain.Abstractions`, reshaped for Rust: the envelope
//! and metadata from Chapter 8, the aggregate from Chapters 7 and 9, the codec seam from
//! Chapter 11.

pub mod aggregate;
pub mod bus;
pub mod codec;
pub mod delay;
pub mod health;
pub mod idempotency;
pub mod ids;
pub mod json_text;
pub mod lock;
pub mod metadata;
pub mod record;
pub mod retry;
pub mod store;
pub mod time;

pub use aggregate::{Aggregate, Command, DecisionContext, DomainError, UnexpectedEvent};
pub use bus::{DispatchCheckpoint, EventBus};
pub use codec::{CodecError, CommandBody, EventCodec, EventPayload};
pub use delay::{
    BlankArgument, DelayQueue, DelayQueueError, DueCommand, DueCommands, RunDue, ScheduledCommand,
};
pub use health::{DispatchHealth, ScheduleHealth};
pub use idempotency::{
    CommandClaim, CommandKey, IdempotencyStore, IdempotencyStoreError, InvalidCommandKey,
    MAXIMUM_COMMAND_KEY_BYTES,
};
pub use ids::{IdError, StreamId, StreamPrefix, TenantId};
pub use json_text::as_system_text_json;
pub use lock::{LockError, WorkflowLock};
pub use metadata::EventMetadata;
pub use record::{NewEvent, RecordedEvent, RelayedEvent};
pub use retry::RetryPolicy;
pub use store::{
    AppendError, BoxError, EventStore, InvalidAppend, ReadError, StreamWindow, error_chain,
    validate_append, validate_process_manager_append, whole_stream,
};
pub use time::{Clock, SystemClock, Timestamp, TimestampError};
