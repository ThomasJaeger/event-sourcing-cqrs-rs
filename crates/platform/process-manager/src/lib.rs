//! Process managers: the policies on the event storming wall, run as event-sourced workflows.
//! Pattern from Chapter 10.
//!
//! A process manager reacts to events from the aggregates it coordinates, and to timeouts it
//! scheduled for itself, by sending commands. It keeps its progress as events on its own stream
//! under the `pm-` prefix, so a crash between two steps resumes from what was stored, and a
//! redelivered message sends the same commands under the same idempotency keys.
//!
//! A reaction is an async function over a [`WorkflowPort`] (ADR 0006): the history of other
//! aggregates, its own stream, the lookup tables it reads, the command pipeline and the delay
//! queue. A host gives it the real ones. The specification runner gives it a world written down
//! in JSON and records every effect, in order.

mod key;
mod port;
mod process;
mod repository;

pub use key::{IdempotencyKey, InvalidKey, MAXIMUM_KEY_BYTES};
pub use port::{PortError, Sent, WorkflowPort};
pub use process::{
    Cause, History, Message, Process, ProcessManager, ReplayError, SystemActor, Timeout,
};
pub use repository::{ProcessManagerRepository, RepositoryError};
