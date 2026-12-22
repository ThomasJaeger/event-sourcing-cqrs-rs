//! One started workflow and what every reaction does with it: read where it stands, record and
//! save its events, and send commands under keys derived from its stream (model.md, "Sending a
//! command").

use kernel::{Aggregate, StreamId, UnexpectedEvent};
use process_manager::{IdempotencyKey, PortError, Process, Sent, WorkflowPort};
use shared_kernel::Money;
use uuid::Uuid;

use super::{OrderFulfillment, Outcome, Stage, Start};
use crate::error::OrderFulfillmentError;
use crate::events::{OrderFulfillmentEvent, OrderFulfillmentStarted};

/// A run of events, such as one per order line, is saved whenever this many are waiting. DynamoDB
/// takes 33 events in one transaction, so no append carries more than the narrowest event store
/// accepts, however long the order (model.md, hotspot 4).
const EVENTS_PER_SAVE: usize = 32;

/// A process whose stream holds its start, with the facts the start fixed taken out once.
#[derive(Debug)]
pub(super) struct Workflow {
    process: Process<OrderFulfillment>,
    start: Start,
}

/// One order's workflow as its stream holds it.
#[derive(Debug)]
pub(super) enum Loaded {
    Started(Workflow),
    /// The stream holds nothing yet: the order was never taken on.
    NotStarted(Process<OrderFulfillment>),
}

impl Workflow {
    /// Replays the workflow that serves this order.
    pub(super) async fn load(
        port: &mut impl WorkflowPort,
        order_id: Uuid,
    ) -> Result<Loaded, PortError> {
        let process = port.load::<OrderFulfillment>(order_id).await?;
        Ok(match process.state().start {
            Some(start) => Loaded::Started(Self { process, start }),
            None => Loaded::NotStarted(process),
        })
    }

    /// Records the start on a process whose stream holds none.
    pub(super) fn begin(
        mut process: Process<OrderFulfillment>,
        started: OrderFulfillmentStarted,
    ) -> Result<Self, UnexpectedEvent> {
        let start = Start::from(&started);
        process.record(OrderFulfillmentEvent::OrderFulfillmentStarted(started))?;
        Ok(Self { process, start })
    }

    pub(super) fn order_id(&self) -> Uuid {
        self.start.order_id
    }

    pub(super) fn order_total(&self) -> Money {
        self.start.order_total
    }

    pub(super) fn payment_id(&self) -> Uuid {
        self.start.payment_id
    }

    pub(super) fn stream(&self) -> &StreamId {
        self.process.stream()
    }

    pub(super) fn stage(&self) -> Stage {
        self.process.state().stage
    }

    pub(super) fn is_finished(&self) -> bool {
        matches!(self.stage(), Stage::Completed | Stage::Cancelled)
    }

    pub(super) fn cancellation_reason(&self) -> Option<&str> {
        self.process.state().cancellation_reason.as_deref()
    }

    pub(super) fn is_cancelling(&self) -> bool {
        self.cancellation_reason().is_some()
    }

    pub(super) fn tracked_shipment(&self) -> Uuid {
        self.process.state().tracked_shipment
    }

    pub(super) fn outcome_of(&self, line_id: Uuid) -> Option<Outcome> {
        self.process
            .state()
            .lines
            .iter()
            .find(|line| line.line_id == line_id)
            .map(|line| line.outcome)
    }

    /// Every recorded outcome, one per line id, in the order the outcomes were first recorded.
    pub(super) fn outcomes(&self) -> impl Iterator<Item = Outcome> + '_ {
        self.process.state().lines.iter().map(|line| line.outcome)
    }

    /// The lines still held, as (line id, inventory id), in the order their outcomes were
    /// recorded.
    pub(super) fn reserved_lines(&self) -> Vec<(Uuid, Uuid)> {
        self.process
            .state()
            .lines
            .iter()
            .filter_map(|line| match line.outcome {
                Outcome::Reserved { inventory_id } => Some((line.line_id, inventory_id)),
                Outcome::Failed | Outcome::Released => None,
            })
            .collect()
    }

    pub(super) fn record(&mut self, event: OrderFulfillmentEvent) -> Result<(), UnexpectedEvent> {
        self.process.record(event)
    }

    pub(super) async fn save(&mut self, port: &mut impl WorkflowPort) -> Result<(), PortError> {
        port.save(&mut self.process).await
    }

    /// Records one event of a run, such as one line's outcome, and saves once enough are waiting.
    pub(super) async fn record_in_run(
        &mut self,
        event: OrderFulfillmentEvent,
        port: &mut impl WorkflowPort,
    ) -> Result<(), OrderFulfillmentError> {
        self.process.record(event)?;
        if self.process.pending().len() >= EVENTS_PER_SAVE {
            port.save(&mut self.process).await?;
        }
        Ok(())
    }

    pub(super) fn line_key(
        &self,
        step: &str,
        line_id: Uuid,
    ) -> Result<IdempotencyKey, OrderFulfillmentError> {
        Ok(IdempotencyKey::for_item(self.stream(), step, line_id)?)
    }

    /// Sends the command of a step that can fail: authorizing the payment or scheduling the
    /// shipment. A rejection and a write conflict both fail the step, and the text that comes back
    /// is the reason the workflow compensates with. Any other failure fails the delivery.
    pub(super) async fn try_step<A: Aggregate>(
        &self,
        port: &mut impl WorkflowPort,
        step: &str,
        command: A::Command,
    ) -> Result<Option<String>, OrderFulfillmentError> {
        let key = IdempotencyKey::for_step(self.stream(), step)?;
        match port.send::<A>(command, &key).await {
            Ok(Sent::Accepted) => Ok(None),
            Ok(Sent::Rejected { message }) => Ok(Some(message)),
            Err(conflict @ PortError::Conflict { .. }) => Ok(Some(conflict.to_string())),
            Err(failure) => Err(failure.into()),
        }
    }

    /// Sends a compensating or completing command. A refusal or a conflict fails the delivery, and
    /// the redelivery sends the command again under the same key.
    pub(super) async fn send<A: Aggregate>(
        &self,
        port: &mut impl WorkflowPort,
        step: &str,
        command: A::Command,
    ) -> Result<(), OrderFulfillmentError> {
        let key = IdempotencyKey::for_step(self.stream(), step)?;
        accepted(port.send::<A>(command, &key).await?)
    }

    /// As [`Workflow::send`], for a step that sends one command per order line.
    pub(super) async fn send_for_line<A: Aggregate>(
        &self,
        port: &mut impl WorkflowPort,
        step: &str,
        line_id: Uuid,
        command: A::Command,
    ) -> Result<(), OrderFulfillmentError> {
        let key = self.line_key(step, line_id)?;
        accepted(port.send::<A>(command, &key).await?)
    }
}

fn accepted(sent: Sent) -> Result<(), OrderFulfillmentError> {
    match sent {
        Sent::Accepted => Ok(()),
        Sent::Rejected { message } => Err(OrderFulfillmentError::Refused { message }),
    }
}
