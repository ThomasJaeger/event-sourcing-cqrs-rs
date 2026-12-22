//! The order fulfillment process manager: what it has decided, and how it answers each message.
//! Pattern from Chapter 10.

mod compensation;
mod facts;
mod reactions;
mod reserving;
mod workflow;

use kernel::{EventCodec, StreamPrefix, UnexpectedEvent};
use process_manager::{Cause, ProcessManager, SystemActor, WorkflowPort};
use shared_kernel::Money;
use uuid::Uuid;

use crate::error::OrderFulfillmentError;
use crate::events::{OrderFulfillmentEvent, OrderFulfillmentOutcome, OrderFulfillmentStarted};
use crate::messages::OrderFulfillmentMessage;

/// One order's fulfillment as its own stream records it: where it stands, what came back for each
/// line it tried, which shipment it asked for, and why it gave up if it did. Nothing here is
/// another aggregate's state. The order's lines, the payment's status and the shipment's progress
/// are read from their histories when a reaction needs them.
#[derive(Debug, Default)]
pub struct OrderFulfillment {
    start: Option<Start>,
    stage: Stage,
    /// Every line tried, in the order its outcome was first recorded. A released line keeps its
    /// place, so the releases follow the order the reservations were recorded in.
    lines: Vec<Line>,
    /// The nil id until a shipment is requested. A shipment event for any other shipment fails
    /// with the id tracked here, nil included (model.md).
    tracked_shipment: Uuid,
    /// Set once the workflow gives up. Every compensating step after it uses this reason, so a
    /// redelivery compensates in the words of the first cause.
    cancellation_reason: Option<String>,
}

/// What the start fixed for good: the order, the total an authorization must match, and the
/// payment id minted for it.
#[derive(Clone, Copy, Debug)]
struct Start {
    order_id: Uuid,
    order_total: Money,
    payment_id: Uuid,
}

impl From<&OrderFulfillmentStarted> for Start {
    fn from(started: &OrderFulfillmentStarted) -> Self {
        Self {
            order_id: started.order_id,
            order_total: started.order_total,
            payment_id: started.payment_id,
        }
    }
}

/// The states of model.md. Finished is Completed or Cancelled; cancelling is a saved reason,
/// whatever the stage.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Stage {
    #[default]
    NotStarted,
    AwaitingPayment,
    AwaitingInventory,
    AwaitingShipment,
    AwaitingDispatch,
    AwaitingDelivery,
    ReleasingInventory,
    VoidingPayment,
    Completed,
    Cancelled,
}

#[derive(Debug)]
struct Line {
    line_id: Uuid,
    outcome: Outcome,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Outcome {
    Reserved { inventory_id: Uuid },
    Failed,
    Released,
}

/// The steps that key its commands and timeouts (model.md, "Streams and keys").
mod step {
    pub(super) const AUTHORIZE_PAYMENT: &str = "authorize-payment";
    pub(super) const RESERVE: &str = "reserve";
    pub(super) const SCHEDULE_SHIPMENT: &str = "schedule-shipment";
    pub(super) const CANCEL_ORDER: &str = "cancel-order";
    pub(super) const RELEASE: &str = "release";
    pub(super) const VOID_PAYMENT: &str = "void-payment";
    pub(super) const MARK_COMPLETED: &str = "mark-completed";
    pub(super) const AWAIT_PAYMENT_TIMEOUT: &str = "await-payment-timeout";
    pub(super) const AWAIT_DISPATCH_TIMEOUT: &str = "await-dispatch-timeout";
}

impl OrderFulfillment {
    /// The shipment this fulfillment asked for, or `None` before it asked for one. The order
    /// cancellation rule reads it, as C#'s guard reads the process manager's `ShipmentId`.
    pub fn shipment_id(&self) -> Option<Uuid> {
        (!self.tracked_shipment.is_nil()).then_some(self.tracked_shipment)
    }

    fn record_outcome(&mut self, line_id: Uuid, outcome: Outcome) {
        match self.lines.iter_mut().find(|line| line.line_id == line_id) {
            Some(line) => line.outcome = outcome,
            None => self.lines.push(Line { line_id, outcome }),
        }
    }
}

fn unexpected(event: &OrderFulfillmentEvent, reason: &'static str) -> UnexpectedEvent {
    UnexpectedEvent {
        aggregate: OrderFulfillment::NAME,
        event_type: event.event_type(),
        reason,
    }
}

impl ProcessManager for OrderFulfillment {
    const NAME: &'static str = "OrderFulfillment";
    const STREAM_PREFIX: StreamPrefix = StreamPrefix::process_manager("pm-order-fulfillment");
    const ACTOR: SystemActor = SystemActor {
        id: Uuid::from_u128(0x0a3f_0514_d51a_4699_9e3b_d311_e5c5_7036),
        service_name: "pm:order-fulfillment",
    };
    const SENDS: &'static [&'static str] = &[
        "AuthorizePayment",
        "ReserveInventory",
        "ScheduleShipment",
        "CancelOrder",
        "ReleaseInventory",
        "VoidPayment",
        "MarkOrderCompleted",
    ];

    type Event = OrderFulfillmentEvent;
    type Message = OrderFulfillmentMessage;
    type Error = OrderFulfillmentError;

    // Like an aggregate's, the fold never re-checks a rule, because a history written under an
    // older rule must still replay. It refuses only what leaves the state meaningless.
    fn evolve(&mut self, event: &OrderFulfillmentEvent) -> Result<(), UnexpectedEvent> {
        match event {
            OrderFulfillmentEvent::OrderFulfillmentStarted(started) => {
                if self.start.is_some() {
                    return Err(unexpected(event, "the workflow has already started"));
                }
                self.start = Some(Start::from(started));
                self.stage = Stage::AwaitingPayment;
            }
            _ if self.start.is_none() => {
                return Err(unexpected(event, "the workflow has not started"));
            }
            OrderFulfillmentEvent::PaymentAuthorizationRecorded(_) => {
                self.stage = Stage::AwaitingInventory;
            }
            OrderFulfillmentEvent::ReservationSucceeded(succeeded) => self.record_outcome(
                succeeded.line_id,
                Outcome::Reserved {
                    inventory_id: succeeded.inventory_id,
                },
            ),
            OrderFulfillmentEvent::ReservationFailed(failed) => {
                self.record_outcome(failed.line_id, Outcome::Failed);
            }
            OrderFulfillmentEvent::InventoryReservationsCompleted(_) => {
                self.stage = Stage::AwaitingShipment;
            }
            OrderFulfillmentEvent::ShipmentSchedulingRequested(requested) => {
                self.stage = Stage::AwaitingDispatch;
                self.tracked_shipment = requested.shipment_id;
            }
            OrderFulfillmentEvent::ShipmentDispatchRecorded(_) => {
                self.stage = Stage::AwaitingDelivery;
            }
            OrderFulfillmentEvent::ShipmentDeliveryRecorded(_) => {}
            OrderFulfillmentEvent::OrderFulfillmentCancellationStarted(cancelling) => {
                self.cancellation_reason = Some(cancelling.reason.clone());
            }
            OrderFulfillmentEvent::ReservationReleased(released) => {
                let line = self
                    .lines
                    .iter_mut()
                    .find(|line| line.line_id == released.line_id)
                    .ok_or_else(|| {
                        unexpected(event, "the released line has no recorded outcome")
                    })?;
                line.outcome = Outcome::Released;
                self.stage = Stage::ReleasingInventory;
            }
            OrderFulfillmentEvent::PaymentVoidRequested(_) => {
                self.stage = Stage::VoidingPayment;
            }
            OrderFulfillmentEvent::OrderFulfillmentCompleted(completed) => {
                self.stage = match completed.outcome {
                    OrderFulfillmentOutcome::Completed => Stage::Completed,
                    OrderFulfillmentOutcome::Cancelled => Stage::Cancelled,
                };
            }
        }
        Ok(())
    }

    async fn react<W: WorkflowPort>(
        message: &OrderFulfillmentMessage,
        cause: &Cause,
        port: &mut W,
    ) -> Result<(), OrderFulfillmentError> {
        match message {
            OrderFulfillmentMessage::OrderPlaced(placed) => {
                reactions::order_placed(placed, cause, port).await
            }
            OrderFulfillmentMessage::OrderCancelled(cancelled) => {
                reactions::order_cancelled(cancelled, port).await
            }
            OrderFulfillmentMessage::PaymentAuthorized(authorized) => {
                reactions::payment_authorized(authorized, cause, port).await
            }
            OrderFulfillmentMessage::ShipmentDispatched(dispatched) => {
                reactions::shipment_dispatched(dispatched, port).await
            }
            OrderFulfillmentMessage::ShipmentDelivered(delivered) => {
                reactions::shipment_delivered(delivered, port).await
            }
            OrderFulfillmentMessage::TimeoutAwaitingPaymentForOrder(timeout) => {
                reactions::payment_timed_out(timeout, port).await
            }
            OrderFulfillmentMessage::TimeoutAwaitingDispatchForOrder(timeout) => {
                reactions::dispatch_timed_out(timeout, port).await
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use kernel::{StreamId, TenantId};
    use process_manager::{Process, ProcessManager, ReplayError};
    use shared_kernel::{Currency, Decimal, Money};
    use uuid::Uuid;

    use super::OrderFulfillment;
    use crate::events::{
        OrderFulfillmentEvent, OrderFulfillmentStarted, PaymentAuthorizationRecorded,
        ReservationFailed, ReservationReleased, ReservationSucceeded,
    };

    const ORDER_ID: Uuid = Uuid::from_u128(0x6f2b_1c1e_4b8a_4d6e_9a51_0c3f_7d2e_8a10);
    const PAYMENT_ID: Uuid = Uuid::from_u128(0x5a7d_2e9c_1b4f_4c83_9e60_f3a8_b1c6_d247);
    const RESERVED_LINE: Uuid = Uuid::from_u128(0x0b7e_3f9d_2c41_4a8e_b6d5_71f0_a9c2_e384);
    const FAILED_LINE: Uuid = Uuid::from_u128(0x5d8c_2a17_6e4f_4b93_a1c0_8f2e_7d6b_4a39);
    const UNTRIED_LINE: Uuid = Uuid::from_u128(0x9a3e_5c71_2b8d_4f06_8e14_d7c2_a5b9_3f60);
    const INVENTORY_ID: Uuid = Uuid::from_u128(0x4e1c_9b72_3a5d_4f80_9c6e_2b7d_8a1f_5e34);

    fn stream() -> StreamId {
        StreamId::new(OrderFulfillment::STREAM_PREFIX, TenantId::DEFAULT, ORDER_ID)
    }

    fn started() -> OrderFulfillmentEvent {
        OrderFulfillmentEvent::OrderFulfillmentStarted(OrderFulfillmentStarted {
            order_id: ORDER_ID,
            order_total: Money::new(Decimal::new(3000, 2), Currency::USD),
            payment_id: PAYMENT_ID,
        })
    }

    fn authorized_with_two_outcomes() -> Vec<OrderFulfillmentEvent> {
        vec![
            started(),
            OrderFulfillmentEvent::PaymentAuthorizationRecorded(PaymentAuthorizationRecorded {}),
            OrderFulfillmentEvent::ReservationSucceeded(ReservationSucceeded {
                line_id: RESERVED_LINE,
                sku: "SKU-1001".to_owned(),
                quantity: 2,
                inventory_id: INVENTORY_ID,
            }),
            OrderFulfillmentEvent::ReservationFailed(ReservationFailed {
                line_id: FAILED_LINE,
                sku: "SKU-2002".to_owned(),
                quantity: 1,
                reason: "No inventory mapping for SKU SKU-2002.".to_owned(),
            }),
        ]
    }

    fn released(line_id: Uuid) -> OrderFulfillmentEvent {
        OrderFulfillmentEvent::ReservationReleased(ReservationReleased { line_id })
    }

    /// The stream version a replay stops at, and the event type it refused there.
    fn refusal(history: Vec<OrderFulfillmentEvent>) -> (u32, &'static str) {
        match Process::<OrderFulfillment>::replay(stream(), history) {
            Err(ReplayError {
                version, source, ..
            }) => (version, source.event_type),
            Ok(process) => panic!("the history replayed to {:?}", process.state()),
        }
    }

    #[test]
    fn an_event_before_the_start_is_refused() {
        let history = vec![OrderFulfillmentEvent::PaymentAuthorizationRecorded(
            PaymentAuthorizationRecorded {},
        )];
        assert_eq!(refusal(history), (1, "PaymentAuthorizationRecorded"));
    }

    #[test]
    fn a_second_start_is_refused() {
        assert_eq!(
            refusal(vec![started(), started()]),
            (2, "OrderFulfillmentStarted")
        );
    }

    #[test]
    fn a_release_of_a_line_with_no_recorded_outcome_is_refused() {
        let mut history = authorized_with_two_outcomes();
        history.push(released(UNTRIED_LINE));
        assert_eq!(refusal(history), (5, "ReservationReleased"));
    }

    // Only a line never tried is refused: the fold re-checks no rule, so a release of a failed
    // line replays, and every released line keeps the place its first outcome gave it.
    #[test]
    fn a_release_of_any_line_with_a_recorded_outcome_replays_in_place() {
        let mut history = authorized_with_two_outcomes();
        history.push(released(FAILED_LINE));
        history.push(released(RESERVED_LINE));
        let process = Process::<OrderFulfillment>::replay(stream(), history).unwrap();
        let lines: Vec<Uuid> = process
            .state()
            .lines
            .iter()
            .map(|line| line.line_id)
            .collect();
        assert_eq!(lines, [RESERVED_LINE, FAILED_LINE]);
        assert_eq!(process.version(), 6);
    }
}
