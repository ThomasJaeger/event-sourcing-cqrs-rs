//! The delay queue: commands a workflow schedules for later, such as a timeout that gives up on a
//! payment (ADR 0008). Pattern from Chapter 10.

use std::future::Future;

use uuid::Uuid;

use crate::idempotency::CommandKey;
use crate::ids::{StreamId, TenantId};
use crate::store::BoxError;
use crate::time::Timestamp;

/// A command to carry out at a later instant, with what its dispatch needs then: the trace it
/// continues, the actor it runs as, and the key that makes it happen once.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScheduledCommand {
    pub fire_at: Timestamp,
    /// The command's wire name, such as `TimeoutAwaitingPaymentForOrder`.
    pub command_type: String,
    /// The command's stored form, a JSON object.
    pub payload: String,
    pub correlation_id: Uuid,
    /// The event whose reaction scheduled the command.
    pub causation_id: Uuid,
    pub actor_id: Uuid,
    pub service_name: String,
    pub idempotency_key: CommandKey,
    /// The stream that scheduled the command, and the step it scheduled it at. Together they
    /// name what a cancellation cancels.
    pub scheduled_by: StreamId,
    pub step: String,
    pub tenant: TenantId,
}

/// A scheduled command that has fallen due, as the queue hands it to the host that runs it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DueCommand {
    pub id: i64,
    /// How many earlier runs failed.
    pub attempts: u32,
    pub command: ScheduledCommand,
}

/// The delay queue failed to answer. Nothing about the commands it holds can be concluded.
#[derive(Debug, thiserror::Error)]
#[error("the delay queue failed")]
pub struct DelayQueueError(#[source] pub BoxError);

/// A step or a cancellation reason held no text. The queue refused it before touching what it
/// holds, as C#'s queue refuses the same arguments.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[error("the delay queue refuses a blank {0}")]
pub struct BlankArgument(pub &'static str);

impl BlankArgument {
    /// Refuses `text` when it is empty or only white space, as C#'s `ThrowIfNullOrWhiteSpace`
    /// does. Both read white space as Unicode's `White_Space` property.
    pub fn check(argument: &'static str, text: &str) -> Result<(), DelayQueueError> {
        if text.trim().is_empty() {
            return Err(DelayQueueError(Box::new(Self(argument))));
        }
        Ok(())
    }
}

/// Where a workflow's reactions schedule commands and cancel them (C#'s `IDelayQueue`).
pub trait DelayQueue: Send + Sync {
    /// Stores the command until its instant. Scheduling the same step twice stores it twice, as
    /// C# does; the second run finds the key completed and does nothing. A blank step is refused
    /// with [`BlankArgument`].
    fn schedule(
        &self,
        command: &ScheduledCommand,
    ) -> impl Future<Output = Result<(), DelayQueueError>> + Send;

    /// Cancels what the stream scheduled at this step and has not yet run. A command running at
    /// that moment is left alone: its own reaction may be the one cancelling it. True when
    /// something was cancelled. A blank step or reason is refused with [`BlankArgument`].
    fn cancel(
        &self,
        scheduled_by: &StreamId,
        step: &str,
        reason: &str,
    ) -> impl Future<Output = Result<bool, DelayQueueError>> + Send;
}

/// A borrowed queue is the queue, so a service can lend the one it owns.
impl<T: DelayQueue> DelayQueue for &T {
    fn schedule(
        &self,
        command: &ScheduledCommand,
    ) -> impl Future<Output = Result<(), DelayQueueError>> + Send {
        T::schedule(self, command)
    }

    fn cancel(
        &self,
        scheduled_by: &StreamId,
        step: &str,
        reason: &str,
    ) -> impl Future<Output = Result<bool, DelayQueueError>> + Send {
        T::cancel(self, scheduled_by, step, reason)
    }
}

/// Runs a due command, as the host's command pipeline runs it. A failure leaves the command due
/// again after a backoff, until the queue gives up on it.
pub trait RunDue: Send + Sync {
    fn run(&self, due: &DueCommand) -> impl Future<Output = Result<(), BoxError>> + Send;
}

/// What a host's worker drains: the commands that have fallen due.
///
/// One call claims a batch of due commands, oldest instant first, and runs each through the
/// runner. One that runs is done. One that fails is due again after the policy's backoff, and
/// after the policy's last attempt it moves to quarantine for an operator. A claimed command is
/// invisible to other workers and to cancellation until its run ends.
pub trait DueCommands: Send + Sync {
    /// Runs what is due at `now`, and answers how many commands it took from the queue.
    fn run_due<R: RunDue>(
        &self,
        now: Timestamp,
        runner: &R,
    ) -> impl Future<Output = Result<usize, DelayQueueError>> + Send;
}
