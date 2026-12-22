//! Giving up: cancelling with a reason, and the two compensations Chapter 10's four branches come
//! down to (model.md, "Cancelling" and "The compensations"). A failed authorization or a payment
//! timeout is branch 1; a failed reservation, a failed shipment request and a dispatch timeout are
//! branches 2 to 4, which differ only in which lines are reserved.

use billing::{Payment, PaymentCommand, VoidPayment};
use fulfillment::{Inventory, InventoryCommand, ReleaseInventory};
use process_manager::{ProcessManager, WorkflowPort};
use sales::{CancelOrder, Order, OrderCommand};

use super::facts::{SKU_TO_INVENTORY_ID, read_order, read_payment, reservation_held};
use super::step;
use super::workflow::Workflow;
use super::{OrderFulfillment, Stage};
use crate::error::OrderFulfillmentError;
use crate::events::{
    OrderFulfillmentCancellationStarted, OrderFulfillmentCompleted, OrderFulfillmentEvent,
    OrderFulfillmentOutcome, PaymentVoidRequested, ReservationReleased, ReservationSucceeded,
};

const RELEASE_REASON: &str = "Order fulfillment released the reservation during compensation.";
const VOID_REASON: &str = "Order fulfillment voided the authorized payment during compensation.";

/// Cancels the workflow, the saved reason winning over the one given. A workflow still awaiting
/// inventory first recovers the reservations it made but never saved, so the compensation
/// releases every line Inventory holds for the order.
pub(super) async fn cancel(
    workflow: &mut Workflow,
    reason: &str,
    port: &mut impl WorkflowPort,
) -> Result<(), OrderFulfillmentError> {
    let reason = workflow.cancellation_reason().unwrap_or(reason).to_owned();
    if workflow.stage() == Stage::AwaitingInventory {
        recover_unsaved_reservations(workflow, port).await?;
    }
    if read_payment(port, workflow.payment_id()).await?.is_none() {
        compensate_without_void(workflow, &reason, port).await
    } else {
        compensate_with_releases(workflow, &reason, port).await
    }
}

/// A delivery that failed after a reservation was accepted but before its outcome was saved
/// leaves stock held that the stream does not know of. The inventory's own history says which.
async fn recover_unsaved_reservations(
    workflow: &mut Workflow,
    port: &mut impl WorkflowPort,
) -> Result<(), OrderFulfillmentError> {
    let order_id = workflow.order_id();
    let order = read_order(port, order_id)
        .await?
        .ok_or(OrderFulfillmentError::AggregateNotFound { id: order_id })?;
    for line in &order.lines {
        if workflow.outcome_of(line.line_id).is_some() {
            continue;
        }
        let Some(inventory_id) = port.look_up(SKU_TO_INVENTORY_ID, &line.sku).await? else {
            continue;
        };
        let Some(held) = reservation_held(port, inventory_id, order_id, line.line_id).await? else {
            continue;
        };
        let recovered = ReservationSucceeded {
            line_id: line.line_id,
            sku: held.sku,
            quantity: held.quantity,
            inventory_id,
        };
        workflow
            .record_in_run(OrderFulfillmentEvent::ReservationSucceeded(recovered), port)
            .await?;
    }
    workflow.save(port).await?;
    Ok(())
}

/// Compensation 1: the payment was never authorized, so there is nothing to release or void.
pub(super) async fn compensate_without_void(
    workflow: &mut Workflow,
    reason: &str,
    port: &mut impl WorkflowPort,
) -> Result<(), OrderFulfillmentError> {
    port.cancel(workflow.stream(), step::AWAIT_PAYMENT_TIMEOUT, reason)
        .await?;
    let reason = save_reason(workflow, reason, port).await?;
    cancel_order(workflow, &reason, port).await?;
    workflow.record(completed(OrderFulfillmentOutcome::Cancelled))?;
    workflow.save(port).await?;
    Ok(())
}

/// Compensation 2: cancel the order, give back every line still reserved, in the order the
/// reservations were recorded, and void the payment.
pub(super) async fn compensate_with_releases(
    workflow: &mut Workflow,
    reason: &str,
    port: &mut impl WorkflowPort,
) -> Result<(), OrderFulfillmentError> {
    port.cancel(workflow.stream(), step::AWAIT_DISPATCH_TIMEOUT, reason)
        .await?;
    let reason = save_reason(workflow, reason, port).await?;
    cancel_order(workflow, &reason, port).await?;
    for (line_id, inventory_id) in workflow.reserved_lines() {
        let release = InventoryCommand::ReleaseInventory(ReleaseInventory {
            inventory_id,
            line_id,
            reason: RELEASE_REASON.to_owned(),
        });
        workflow
            .send_for_line::<Inventory>(port, step::RELEASE, line_id, release)
            .await?;
        let released = ReservationReleased { line_id };
        workflow
            .record_in_run(OrderFulfillmentEvent::ReservationReleased(released), port)
            .await?;
    }
    workflow.save(port).await?;
    void_payment(workflow, port).await?;
    workflow.record(OrderFulfillmentEvent::PaymentVoidRequested(
        PaymentVoidRequested { reason },
    ))?;
    workflow.record(completed(OrderFulfillmentOutcome::Cancelled))?;
    workflow.save(port).await?;
    Ok(())
}

/// Voids the authorization the workflow asked for.
pub(super) async fn void_payment(
    workflow: &Workflow,
    port: &mut impl WorkflowPort,
) -> Result<(), OrderFulfillmentError> {
    let void = PaymentCommand::VoidPayment(VoidPayment {
        payment_id: workflow.payment_id(),
        reason: VOID_REASON.to_owned(),
    });
    workflow
        .send::<Payment>(port, step::VOID_PAYMENT, void)
        .await
}

/// Saves the reason before any compensating send, so a redelivery after a crash compensates for
/// the same reason. Returns the reason every later step uses: the first one saved.
async fn save_reason(
    workflow: &mut Workflow,
    reason: &str,
    port: &mut impl WorkflowPort,
) -> Result<String, OrderFulfillmentError> {
    if let Some(saved) = workflow.cancellation_reason() {
        return Ok(saved.to_owned());
    }
    workflow.record(OrderFulfillmentEvent::OrderFulfillmentCancellationStarted(
        OrderFulfillmentCancellationStarted {
            reason: reason.to_owned(),
        },
    ))?;
    workflow.save(port).await?;
    Ok(reason.to_owned())
}

async fn cancel_order(
    workflow: &Workflow,
    reason: &str,
    port: &mut impl WorkflowPort,
) -> Result<(), OrderFulfillmentError> {
    let cancel = OrderCommand::CancelOrder(CancelOrder {
        order_id: workflow.order_id(),
        reason: reason.to_owned(),
        issued_by_user_id: OrderFulfillment::ACTOR.id,
    });
    workflow
        .send::<Order>(port, step::CANCEL_ORDER, cancel)
        .await
}

pub(super) fn completed(outcome: OrderFulfillmentOutcome) -> OrderFulfillmentEvent {
    OrderFulfillmentEvent::OrderFulfillmentCompleted(OrderFulfillmentCompleted { outcome })
}
