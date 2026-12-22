//! The return workflow: restock what came back, then void the order's payment. Pattern from
//! Chapter 10.

use billing::{Payment, PaymentCommand, VoidPayment};
use kernel::{EventCodec, StreamPrefix, UnexpectedEvent};
use process_manager::{
    Cause, IdempotencyKey, PortError, Process, ProcessManager, Sent, SystemActor, WorkflowPort,
};
use uuid::Uuid;

use crate::ORDER_ID_TO_PAYMENT_ID;
use crate::error::ReturnError;
use crate::events::{
    InventoryRestockRecorded, PaymentVoidRecorded, ReturnEvent, ReturnProcessingCompleted,
    ReturnProcessingStarted, ReturnProcessingStuck,
};
use crate::messages::ReturnMessage;
use crate::restock::restock_lines;
use crate::shipment::ReturnedShipment;

const VOID_PAYMENT: &str = "void-payment";

/// Where one order's return stands. The workflow keeps only how far it got; the shipment's lines
/// and the order's payment are read again from their own sources on every delivery.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ReturnWorkflow {
    #[default]
    NotStarted,
    RestockingInventory,
    VoidingPayment,
    Completed,
    Stuck,
}

impl ProcessManager for ReturnWorkflow {
    const NAME: &'static str = "Return";
    const STREAM_PREFIX: StreamPrefix = StreamPrefix::process_manager("pm-return");
    const ACTOR: SystemActor = SystemActor {
        id: Uuid::from_u128(0xf376_43fd_25b9_42f2_95dd_b433_4630_fbc5),
        service_name: "pm:return",
    };
    const SENDS: &'static [&'static str] = &["AdjustInventory", "VoidPayment"];

    type Event = ReturnEvent;
    type Message = ReturnMessage;
    type Error = ReturnError;

    // C# applies whatever its stream holds. Rust refuses the two histories that leave the state
    // meaningless (model.md, hotspot 11) and otherwise follows the event, whatever came before.
    fn evolve(&mut self, event: &ReturnEvent) -> Result<(), UnexpectedEvent> {
        *self = match (*self, event) {
            (Self::NotStarted, ReturnEvent::ReturnProcessingStarted(_)) => {
                Self::RestockingInventory
            }
            (Self::NotStarted, _) => return Err(unexpected(event, "the return has not started")),
            (_, ReturnEvent::ReturnProcessingStarted(_)) => {
                return Err(unexpected(event, "the return has already started"));
            }
            (_, ReturnEvent::InventoryRestockRecorded(_)) => Self::VoidingPayment,
            // The void is saved beside the completion, which is what moves the state.
            (state, ReturnEvent::PaymentVoidRecorded(_)) => state,
            (_, ReturnEvent::ReturnProcessingCompleted(_)) => Self::Completed,
            (_, ReturnEvent::ReturnProcessingStuck(_)) => Self::Stuck,
        };
        Ok(())
    }

    async fn react<W: WorkflowPort>(
        message: &ReturnMessage,
        _cause: &Cause,
        port: &mut W,
    ) -> Result<(), ReturnError> {
        match message {
            ReturnMessage::ShipmentReturned(returned) => {
                Self::on_shipment_returned(returned.shipment_id, port).await
            }
        }
    }
}

impl ReturnWorkflow {
    // Each step leaves the state where the next one begins, so a new return runs all three in one
    // delivery and a redelivered one resumes at the first step it had not saved. A completed or
    // stuck return matches none of them and does nothing.
    async fn on_shipment_returned<W: WorkflowPort>(
        shipment_id: Uuid,
        port: &mut W,
    ) -> Result<(), ReturnError> {
        let shipment = ReturnedShipment::read(shipment_id, port).await?;
        let mut process = port.load::<Self>(shipment.order_id).await?;
        if *process.state() == Self::NotStarted {
            process.record(ReturnEvent::ReturnProcessingStarted(
                ReturnProcessingStarted {
                    order_id: shipment.order_id,
                },
            ))?;
            port.save(&mut process).await?;
        }
        if *process.state() == Self::RestockingInventory {
            Self::restock(&mut process, &shipment, port).await?;
        }
        if *process.state() == Self::VoidingPayment {
            Self::void_payment(&mut process, shipment.order_id, port).await?;
        }
        Ok(())
    }

    // The restock records no per-line outcome, so a retried return sends every line again under
    // the same keys, and the command pipeline answers the repeats from its receipts.
    async fn restock<W: WorkflowPort>(
        process: &mut Process<Self>,
        shipment: &ReturnedShipment,
        port: &mut W,
    ) -> Result<(), ReturnError> {
        let failures =
            restock_lines(process.stream(), shipment.order_id, &shipment.lines, port).await?;
        if failures.is_empty() {
            process.record(ReturnEvent::InventoryRestockRecorded(
                InventoryRestockRecorded {},
            ))?;
            port.save(process).await?;
            return Ok(());
        }
        // A return has no compensation. What went back on the shelf stays there, and the reason
        // counts it for the person who resolves the return (model.md, hotspot 9).
        let restocked = shipment.lines.len().saturating_sub(failures.len());
        let reason = format!(
            "Restock for order {} could not complete: {}. {restocked} line(s) were restocked and \
             are not reversed.",
            shipment.order_id,
            failures.join("; ")
        );
        Self::halt(process, reason, port).await
    }

    // Void, never refund: the return never captured the payment (model.md, hotspot 8).
    async fn void_payment<W: WorkflowPort>(
        process: &mut Process<Self>,
        order_id: Uuid,
        port: &mut W,
    ) -> Result<(), ReturnError> {
        let Some(payment_id) = port
            .look_up(ORDER_ID_TO_PAYMENT_ID, &order_id.to_string())
            .await?
        else {
            let reason = format!("No payment mapping for order {order_id}.");
            return Self::halt(process, reason, port).await;
        };
        let key = IdempotencyKey::for_step(process.stream(), VOID_PAYMENT)?;
        let void = PaymentCommand::VoidPayment(VoidPayment {
            payment_id,
            reason: format!("Void for returned order {order_id}."),
        });
        let failure = match port.send::<Payment>(void, &key).await {
            Ok(Sent::Accepted) => None,
            Ok(Sent::Rejected { message }) => Some(message),
            // The void is a step that can fail, so a write conflict on the payment is its failure,
            // in the conflict's own words. A restock's conflict escapes instead, because the
            // line's receipt makes the retry safe (model.md, hotspot 2).
            Err(conflict @ PortError::Conflict { .. }) => Some(conflict.to_string()),
            Err(error) => return Err(error.into()),
        };
        match failure {
            None => {
                process.record(ReturnEvent::PaymentVoidRecorded(PaymentVoidRecorded {}))?;
                process.record(ReturnEvent::ReturnProcessingCompleted(
                    ReturnProcessingCompleted {},
                ))?;
                port.save(process).await?;
                Ok(())
            }
            Some(message) => {
                let reason = format!("Void payment failed for order {order_id}: {message}");
                Self::halt(process, reason, port).await
            }
        }
    }

    /// Halts the return at Stuck, for a person to resolve.
    async fn halt<W: WorkflowPort>(
        process: &mut Process<Self>,
        reason: String,
        port: &mut W,
    ) -> Result<(), ReturnError> {
        process.record(ReturnEvent::ReturnProcessingStuck(ReturnProcessingStuck {
            reason,
        }))?;
        port.save(process).await?;
        Ok(())
    }
}

fn unexpected(event: &ReturnEvent, reason: &'static str) -> UnexpectedEvent {
    UnexpectedEvent {
        aggregate: ReturnWorkflow::NAME,
        event_type: event.event_type(),
        reason,
    }
}

// A specification holds only histories that replay, so the two `evolve` refuses are pinned here.
// So is the states table: the void and the completion are always saved together, so no reaction
// shows which of the two moves the state. So is the actor, which no effect the specification
// compares carries.
#[cfg(test)]
mod tests {
    use super::*;

    const ORDER: Uuid = Uuid::from_u128(0x6f2b_1c1e_4b8a_4d6e_9a51_0c3f_7d2e_8a10);

    fn started() -> ReturnEvent {
        ReturnEvent::ReturnProcessingStarted(ReturnProcessingStarted { order_id: ORDER })
    }

    fn restocked() -> ReturnEvent {
        ReturnEvent::InventoryRestockRecorded(InventoryRestockRecorded {})
    }

    fn voided() -> ReturnEvent {
        ReturnEvent::PaymentVoidRecorded(PaymentVoidRecorded {})
    }

    fn completed() -> ReturnEvent {
        ReturnEvent::ReturnProcessingCompleted(ReturnProcessingCompleted {})
    }

    fn stuck() -> ReturnEvent {
        ReturnEvent::ReturnProcessingStuck(ReturnProcessingStuck {
            reason: "No payment mapping for order 6f2b1c1e-4b8a-4d6e-9a51-0c3f7d2e8a10.".to_owned(),
        })
    }

    fn replay(history: &[ReturnEvent]) -> Result<ReturnWorkflow, UnexpectedEvent> {
        let mut state = ReturnWorkflow::default();
        for event in history {
            state.evolve(event)?;
        }
        Ok(state)
    }

    #[test]
    fn every_event_before_the_start_is_a_corrupt_history() {
        for event in [restocked(), voided(), completed(), stuck()] {
            assert_eq!(
                replay(std::slice::from_ref(&event)),
                Err(UnexpectedEvent {
                    aggregate: "Return",
                    event_type: event.event_type(),
                    reason: "the return has not started",
                })
            );
        }
    }

    #[test]
    fn a_second_start_is_a_corrupt_history_at_every_stage() {
        for history in [
            vec![started()],
            vec![started(), restocked()],
            vec![started(), restocked(), voided(), completed()],
            vec![started(), stuck()],
        ] {
            let mut started_twice = history;
            started_twice.push(started());
            assert_eq!(
                replay(&started_twice),
                Err(UnexpectedEvent {
                    aggregate: "Return",
                    event_type: "ReturnProcessingStarted",
                    reason: "the return has already started",
                })
            );
        }
    }

    #[test]
    fn each_event_enters_the_state_the_states_table_names() {
        assert_eq!(replay(&[]), Ok(ReturnWorkflow::NotStarted));
        assert_eq!(
            replay(&[started()]),
            Ok(ReturnWorkflow::RestockingInventory)
        );
        assert_eq!(
            replay(&[started(), restocked()]),
            Ok(ReturnWorkflow::VoidingPayment)
        );
        assert_eq!(
            replay(&[started(), restocked(), voided()]),
            Ok(ReturnWorkflow::VoidingPayment)
        );
        assert_eq!(
            replay(&[started(), restocked(), voided(), completed()]),
            Ok(ReturnWorkflow::Completed)
        );
        assert_eq!(replay(&[started(), stuck()]), Ok(ReturnWorkflow::Stuck));
    }

    // Evolve re-checks no rule, so history written after a return got stuck, by hand or by
    // another writer, still loads.
    #[test]
    fn a_history_that_carries_on_after_getting_stuck_still_replays() {
        assert_eq!(
            replay(&[started(), stuck(), restocked()]),
            Ok(ReturnWorkflow::VoidingPayment)
        );
    }

    #[test]
    fn the_return_writes_and_sends_as_its_own_system_actor() {
        assert_eq!(
            ReturnWorkflow::ACTOR.id,
            Uuid::parse_str("f37643fd-25b9-42f2-95dd-b4334630fbc5").unwrap()
        );
        assert_eq!(ReturnWorkflow::ACTOR.service_name, "pm:return");
    }
}
