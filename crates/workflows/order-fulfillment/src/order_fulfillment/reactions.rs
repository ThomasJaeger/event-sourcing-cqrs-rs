//! How the workflow answers each message (model.md, "Reactions").

use std::time::Duration;

use billing::{AuthorizePayment, Payment, PaymentAuthorized, PaymentCommand};
use fulfillment::{
    ScheduleShipment, Shipment, ShipmentCommand, ShipmentDelivered, ShipmentDispatched,
    ShipmentLine,
};
use process_manager::{Cause, Process, WorkflowPort};
use sales::{MarkOrderCompleted, Order, OrderCancelled, OrderCommand, OrderPlaced};
use uuid::Uuid;

use super::compensation::{
    cancel, compensate_with_releases, compensate_without_void, completed, void_payment,
};
use super::facts::{OrderFacts, read_order, read_payment, read_shipment};
use super::reserving::reserve_pending_lines;
use super::step;
use super::workflow::{Loaded, Workflow};
use super::{OrderFulfillment, Outcome, Stage};
use crate::error::OrderFulfillmentError;
use crate::events::{
    InventoryReservationsCompleted, OrderFulfillmentEvent, OrderFulfillmentOutcome,
    OrderFulfillmentStarted, PaymentAuthorizationRecorded, ShipmentDeliveryRecorded,
    ShipmentDispatchRecorded, ShipmentSchedulingRequested,
};
use crate::messages::{TimeoutAwaitingDispatchForOrder, TimeoutAwaitingPaymentForOrder};

/// Billing gets an hour to authorize the order total.
const PAYMENT_WINDOW: Duration = Duration::from_secs(60 * 60);

/// The carrier gets two days to dispatch the shipment.
const DISPATCH_WINDOW: Duration = Duration::from_secs(2 * 24 * 60 * 60);

/// The placeholder Billing authorizes with until a checkout carries the customer's real payment
/// method (model.md, hotspot 6).
const SYSTEM_ORCHESTRATED: &str = "system-orchestrated";

const ORDER_CANCELLED_BY_CUSTOMER: &str = "Order cancelled by customer.";

/// Takes the order on, then asks for the payment. A redelivered placement records nothing twice
/// and asks for the authorization again under the same key.
pub(super) async fn order_placed(
    placed: &OrderPlaced,
    cause: &Cause,
    port: &mut impl WorkflowPort,
) -> Result<(), OrderFulfillmentError> {
    let mut workflow = match Workflow::load(port, placed.order_id).await? {
        Loaded::Started(workflow) => workflow,
        Loaded::NotStarted(process) => start(process, placed, cause, port).await?,
    };
    if workflow.is_finished() {
        return Ok(());
    }
    if let Some(reason) = workflow.cancellation_reason().map(str::to_owned) {
        return cancel(&mut workflow, &reason, port).await;
    }
    if workflow.stage() != Stage::AwaitingPayment {
        return Ok(());
    }
    // A missing order stream is not a cancelled one.
    let order = read_order(port, workflow.order_id()).await?;
    if order.is_some_and(|order| order.cancelled) {
        return cancel(&mut workflow, ORDER_CANCELLED_BY_CUSTOMER, port).await;
    }
    authorize_payment(&mut workflow, port).await
}

/// Mints the payment id and saves it with the start before any command carries it. The timeout
/// is scheduled first, so a crash before the save leaves a timeout that finds nothing to do rather
/// than a started workflow with no deadline.
async fn start(
    process: Process<OrderFulfillment>,
    placed: &OrderPlaced,
    cause: &Cause,
    port: &mut impl WorkflowPort,
) -> Result<Workflow, OrderFulfillmentError> {
    let started = OrderFulfillmentStarted {
        order_id: placed.order_id,
        order_total: placed.total,
        payment_id: port.new_id(),
    };
    let mut workflow = Workflow::begin(process, started)?;
    let timeout = TimeoutAwaitingPaymentForOrder {
        order_id: placed.order_id,
    };
    let fire_at = cause.occurred_utc.plus(PAYMENT_WINDOW)?;
    port.schedule(
        workflow.stream(),
        step::AWAIT_PAYMENT_TIMEOUT,
        &timeout,
        fire_at,
    )
    .await?;
    workflow.save(port).await?;
    Ok(workflow)
}

async fn authorize_payment(
    workflow: &mut Workflow,
    port: &mut impl WorkflowPort,
) -> Result<(), OrderFulfillmentError> {
    let authorize = PaymentCommand::AuthorizePayment(AuthorizePayment {
        payment_id: workflow.payment_id(),
        order_id: workflow.order_id(),
        amount: workflow.order_total(),
        payment_method_reference: SYSTEM_ORCHESTRATED.to_owned(),
    });
    match workflow
        .try_step::<Payment>(port, step::AUTHORIZE_PAYMENT, authorize)
        .await?
    {
        None => Ok(()),
        Some(failure) => compensate_without_void(workflow, &failure, port).await,
    }
}

/// Moves the workflow from payment to inventory to shipment, or resumes a compensation the
/// authorization arrived in the middle of.
pub(super) async fn payment_authorized(
    authorized: &PaymentAuthorized,
    cause: &Cause,
    port: &mut impl WorkflowPort,
) -> Result<(), OrderFulfillmentError> {
    let mut workflow = match Workflow::load(port, authorized.order_id).await? {
        Loaded::Started(workflow) => workflow,
        Loaded::NotStarted(process) => {
            return Err(OrderFulfillmentError::NotStartedForPayment {
                stream: process.stream().clone(),
                order_id: authorized.order_id,
            });
        }
    };
    // Money compares by value and currency, so 30.00 matches 30.0.
    if authorized.payment_id != workflow.payment_id() || authorized.amount != workflow.order_total()
    {
        return Err(OrderFulfillmentError::PaymentMismatch {
            payment_id: authorized.payment_id,
            stream: workflow.stream().clone(),
        });
    }
    port.cancel(
        workflow.stream(),
        step::AWAIT_PAYMENT_TIMEOUT,
        "Payment authorized.",
    )
    .await?;
    if workflow.stage() == Stage::Cancelled {
        return void_if_still_authorized(&workflow, port).await;
    }
    if workflow.is_finished() {
        return Ok(());
    }
    if let Some(reason) = workflow.cancellation_reason().map(str::to_owned) {
        return compensate_with_releases(&mut workflow, &reason, port).await;
    }
    if workflow.stage() == Stage::AwaitingPayment {
        workflow.record(OrderFulfillmentEvent::PaymentAuthorizationRecorded(
            PaymentAuthorizationRecorded {},
        ))?;
        workflow.save(port).await?;
    }
    reserve_and_ship(&mut workflow, cause, port).await
}

/// A workflow awaiting inventory reserves its pending lines and requests the shipment; one
/// awaiting dispatch, including one that just got there, asks Fulfillment to schedule it. A
/// redelivery after the request sends the same shipment id again under the same key.
async fn reserve_and_ship(
    workflow: &mut Workflow,
    cause: &Cause,
    port: &mut impl WorkflowPort,
) -> Result<(), OrderFulfillmentError> {
    if !matches!(
        workflow.stage(),
        Stage::AwaitingInventory | Stage::AwaitingDispatch
    ) {
        return Ok(());
    }
    let order = read_order(port, workflow.order_id()).await?.ok_or(
        OrderFulfillmentError::OrderNotFound {
            order_id: workflow.order_id(),
        },
    )?;
    if order.cancelled {
        return cancel(workflow, ORDER_CANCELLED_BY_CUSTOMER, port).await;
    }
    if workflow.stage() == Stage::AwaitingInventory {
        reserve_pending_lines(workflow, &order, port).await?;
        if !every_line_reserved(workflow, &order) {
            let reason = format!(
                "Inventory reservations could not be completed for order {}.",
                workflow.order_id()
            );
            return compensate_with_releases(workflow, &reason, port).await;
        }
        request_shipment(workflow, cause, port).await?;
    }
    schedule_shipment(workflow, &order, port).await
}

/// A workflow that gave up before the authorization arrived voids it, unless Billing already
/// shows it captured, voided or refunded.
async fn void_if_still_authorized(
    workflow: &Workflow,
    port: &mut impl WorkflowPort,
) -> Result<(), OrderFulfillmentError> {
    let payment = read_payment(port, workflow.payment_id()).await?;
    if payment.is_some_and(|payment| payment.authorized) {
        void_payment(workflow, port).await?;
    }
    Ok(())
}

// As C# decides it: as many outcomes as the order has lines, every one of them reserved. The
// workflow keeps one outcome per line id, so an order history that lists a line twice falls short
// and compensates instead of shipping the line twice.
fn every_line_reserved(workflow: &Workflow, order: &OrderFacts) -> bool {
    workflow.outcomes().count() == order.lines.len()
        && workflow
            .outcomes()
            .all(|outcome| matches!(outcome, Outcome::Reserved { .. }))
}

/// Mints the shipment id and saves it before the command that carries it is sent, with the
/// dispatch timeout scheduled ahead of the save.
async fn request_shipment(
    workflow: &mut Workflow,
    cause: &Cause,
    port: &mut impl WorkflowPort,
) -> Result<(), OrderFulfillmentError> {
    let shipment_id = port.new_id();
    workflow.record(OrderFulfillmentEvent::InventoryReservationsCompleted(
        InventoryReservationsCompleted {},
    ))?;
    workflow.record(OrderFulfillmentEvent::ShipmentSchedulingRequested(
        ShipmentSchedulingRequested { shipment_id },
    ))?;
    let timeout = TimeoutAwaitingDispatchForOrder {
        order_id: workflow.order_id(),
    };
    let fire_at = cause.occurred_utc.plus(DISPATCH_WINDOW)?;
    port.schedule(
        workflow.stream(),
        step::AWAIT_DISPATCH_TIMEOUT,
        &timeout,
        fire_at,
    )
    .await?;
    workflow.save(port).await?;
    Ok(())
}

/// Asks Fulfillment for one shipment carrying every order line to the order's address.
async fn schedule_shipment(
    workflow: &mut Workflow,
    order: &OrderFacts,
    port: &mut impl WorkflowPort,
) -> Result<(), OrderFulfillmentError> {
    let order_id = workflow.order_id();
    let destination = order
        .shipping_address
        .clone()
        .ok_or(OrderFulfillmentError::ShippingAddressMissing { order_id })?;
    let lines = order
        .lines
        .iter()
        .map(|line| ShipmentLine {
            order_id,
            line_id: line.line_id,
            sku: line.sku.clone(),
            quantity: line.quantity,
        })
        .collect();
    let schedule = ShipmentCommand::ScheduleShipment(ScheduleShipment {
        shipment_id: workflow.tracked_shipment(),
        order_id,
        destination,
        lines,
    });
    match workflow
        .try_step::<Shipment>(port, step::SCHEDULE_SHIPMENT, schedule)
        .await?
    {
        None => Ok(()),
        Some(failure) => compensate_with_releases(workflow, &failure, port).await,
    }
}

pub(super) async fn shipment_dispatched(
    dispatched: &ShipmentDispatched,
    port: &mut impl WorkflowPort,
) -> Result<(), OrderFulfillmentError> {
    let mut workflow = tracking(dispatched.shipment_id, port).await?;
    port.cancel(
        workflow.stream(),
        step::AWAIT_DISPATCH_TIMEOUT,
        "Shipment dispatched.",
    )
    .await?;
    if workflow.stage() == Stage::AwaitingDispatch && !workflow.is_cancelling() {
        workflow.record(OrderFulfillmentEvent::ShipmentDispatchRecorded(
            ShipmentDispatchRecorded {},
        ))?;
        workflow.save(port).await?;
    }
    Ok(())
}

/// Completes the order, and saves the delivery with the completion in one append, so the stream
/// never shows a delivery the workflow did not finish.
pub(super) async fn shipment_delivered(
    delivered: &ShipmentDelivered,
    port: &mut impl WorkflowPort,
) -> Result<(), OrderFulfillmentError> {
    let mut workflow = tracking(delivered.shipment_id, port).await?;
    if workflow.stage() != Stage::AwaitingDelivery || workflow.is_cancelling() {
        return Ok(());
    }
    workflow.record(OrderFulfillmentEvent::ShipmentDeliveryRecorded(
        ShipmentDeliveryRecorded {},
    ))?;
    let complete = OrderCommand::MarkOrderCompleted(MarkOrderCompleted {
        order_id: workflow.order_id(),
    });
    workflow
        .send::<Order>(port, step::MARK_COMPLETED, complete)
        .await?;
    workflow.record(completed(OrderFulfillmentOutcome::Completed))?;
    workflow.save(port).await?;
    Ok(())
}

/// The workflow a shipment event belongs to. Shipment events carry no order id, so the shipment's
/// own history names the order, and the workflow must be the one that requested this shipment.
async fn tracking(
    shipment_id: Uuid,
    port: &mut impl WorkflowPort,
) -> Result<Workflow, OrderFulfillmentError> {
    let shipment = read_shipment(port, shipment_id)
        .await?
        .ok_or(OrderFulfillmentError::AggregateNotFound { id: shipment_id })?;
    let workflow = match Workflow::load(port, shipment.order_id).await? {
        Loaded::Started(workflow) => workflow,
        Loaded::NotStarted(process) => {
            return Err(OrderFulfillmentError::NotStartedForShipment {
                stream: process.stream().clone(),
                shipment_id,
            });
        }
    };
    if workflow.tracked_shipment() != shipment_id {
        return Err(OrderFulfillmentError::TracksAnotherShipment {
            stream: workflow.stream().clone(),
            tracked: workflow.tracked_shipment(),
            shipment_id,
        });
    }
    Ok(workflow)
}

pub(super) async fn order_cancelled(
    cancelled: &OrderCancelled,
    port: &mut impl WorkflowPort,
) -> Result<(), OrderFulfillmentError> {
    let Loaded::Started(mut workflow) = Workflow::load(port, cancelled.order_id).await? else {
        return Ok(());
    };
    if workflow.is_finished() {
        return Ok(());
    }
    cancel(&mut workflow, &cancelled.reason, port).await
}

pub(super) async fn payment_timed_out(
    timeout: &TimeoutAwaitingPaymentForOrder,
    port: &mut impl WorkflowPort,
) -> Result<(), OrderFulfillmentError> {
    let Loaded::Started(mut workflow) = Workflow::load(port, timeout.order_id).await? else {
        return Ok(());
    };
    if workflow.stage() != Stage::AwaitingPayment {
        return Ok(());
    }
    // A payment Billing already knows of is an authorization still on its way.
    if read_payment(port, workflow.payment_id()).await?.is_some() {
        return Ok(());
    }
    let reason = format!(
        "Payment authorization timed out for order {}.",
        workflow.order_id()
    );
    compensate_without_void(&mut workflow, &reason, port).await
}

pub(super) async fn dispatch_timed_out(
    timeout: &TimeoutAwaitingDispatchForOrder,
    port: &mut impl WorkflowPort,
) -> Result<(), OrderFulfillmentError> {
    let Loaded::Started(mut workflow) = Workflow::load(port, timeout.order_id).await? else {
        return Ok(());
    };
    if workflow.is_finished() {
        return Ok(());
    }
    if let Some(reason) = workflow.cancellation_reason().map(str::to_owned) {
        return compensate_with_releases(&mut workflow, &reason, port).await;
    }
    if workflow.stage() != Stage::AwaitingDispatch {
        return Ok(());
    }
    // A shipment that has left the scheduled state is a dispatch event still on its way.
    let shipment = read_shipment(port, workflow.tracked_shipment()).await?;
    if shipment.is_some_and(|shipment| !shipment.still_scheduled) {
        return Ok(());
    }
    let reason = format!(
        "Shipment dispatch timed out for order {}.",
        workflow.order_id()
    );
    compensate_with_releases(&mut workflow, &reason, port).await
}
