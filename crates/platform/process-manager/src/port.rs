//! Everything a reaction may touch, as one port (ADR 0006).

use std::future::Future;

use kernel::{Aggregate, BoxError, StreamId, Timestamp};
use uuid::Uuid;

use crate::key::IdempotencyKey;
use crate::process::{History, Process, ProcessManager, ReplayError, Timeout};

/// How the command pipeline answered a command a process manager sent.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Sent {
    /// The aggregate accepted the command now, or had accepted it before under the same key.
    Accepted,
    /// The aggregate refused it, in the business's own words.
    Rejected { message: String },
}

/// A failure of the machinery around a reaction rather than a business answer.
#[derive(Debug, thiserror::Error)]
pub enum PortError {
    /// Another writer appended to the stream after it was read. The text is the C# one, because a
    /// workflow that treats a conflicting send as a failed step records it as the reason.
    #[error("Concurrency conflict on stream {stream} at expected version {expected_version}.")]
    Conflict {
        stream: StreamId,
        expected_version: u32,
    },
    /// A stream holds an event this build cannot read, or one its reader refuses to replay.
    #[error("stream {stream} cannot be read at version {version}")]
    Corrupt {
        stream: StreamId,
        version: u32,
        #[source]
        source: BoxError,
    },
    /// The store, a lookup table, the command pipeline or the delay queue failed to answer. It
    /// shows the failure's own text, as C# lets the exception propagate unchanged, and it is
    /// never a business answer: a reaction lets it escape unrecorded, so the delivery is retried.
    #[error(transparent)]
    Failed(BoxError),
}

impl From<ReplayError> for PortError {
    fn from(error: ReplayError) -> Self {
        Self::Corrupt {
            stream: error.stream,
            version: error.version,
            source: Box::new(error.source),
        }
    }
}

/// The world as one reaction sees it, bound to the tenant and cause of the message it answers.
///
/// A host builds one per delivered message over the event store, the lookup tables, the command
/// pipeline and the delay queue. The specification runner builds one from a scenario's `given`
/// and records every effect in order. Every method takes `&mut self` because a reaction runs its
/// steps one at a time, and the order is part of the behavior.
pub trait WorkflowPort: Send {
    /// One aggregate's history, decoded and upcast, oldest first. Empty when it does not exist. A
    /// reaction folds what it needs from the events; it never sees another aggregate's state.
    ///
    /// Only [`History::replay`] builds the answer, so a reaction folds facts only from a history
    /// the aggregate itself accepts. One it refuses fails with [`PortError::Corrupt`], as loading
    /// that aggregate for a command would.
    fn history<A: Aggregate>(
        &mut self,
        id: Uuid,
    ) -> impl Future<Output = Result<History<A>, PortError>> + Send;

    /// A process manager instance, replayed from its stream. One with no stored events comes
    /// back in its default state at version zero.
    fn load<P: ProcessManager>(
        &mut self,
        id: Uuid,
    ) -> impl Future<Output = Result<Process<P>, PortError>> + Send;

    /// Appends what the process recorded since it was loaded or last saved, after the version it
    /// reached, and marks it stored. A stale version is [`PortError::Conflict`] and keeps the
    /// events pending. Nothing pending appends nothing.
    fn save<P: ProcessManager>(
        &mut self,
        process: &mut Process<P>,
    ) -> impl Future<Output = Result<(), PortError>> + Send;

    /// Reads one entry of a lookup table a projection keeps for workflows, such as the inventory
    /// that holds a SKU. `None` when the table has no entry for the key.
    fn look_up(
        &mut self,
        table: &'static str,
        key: &str,
    ) -> impl Future<Output = Result<Option<Uuid>, PortError>> + Send;

    /// Sends a command to one aggregate under the process manager's actor and the message's
    /// cause. A refusal is [`Sent::Rejected`]; a conflict on the aggregate's stream is
    /// [`PortError::Conflict`], left to the workflow to treat as a failed step or to escape.
    fn send<A: Aggregate>(
        &mut self,
        command: A::Command,
        key: &IdempotencyKey,
    ) -> impl Future<Output = Result<Sent, PortError>> + Send;

    /// Schedules a timeout to be delivered back at `fire_at`, keyed by the scheduling stream and
    /// step so a redelivered message schedules it once.
    fn schedule<T: Timeout>(
        &mut self,
        scheduled_by: &StreamId,
        step: &'static str,
        timeout: &T,
        fire_at: Timestamp,
    ) -> impl Future<Output = Result<(), PortError>> + Send;

    /// Cancels every pending timeout the stream scheduled at this step. Cancelling one that
    /// already fired, or was never scheduled, changes nothing.
    fn cancel(
        &mut self,
        scheduled_by: &StreamId,
        step: &'static str,
        reason: &str,
    ) -> impl Future<Output = Result<(), PortError>> + Send;

    /// A fresh id for something the process manager is about to ask for, such as a payment.
    fn new_id(&mut self) -> Uuid;
}
