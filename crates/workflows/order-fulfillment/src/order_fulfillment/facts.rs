//! The facts a reaction folds from another aggregate's history (model.md, "What the workflows
//! read"). Each fold keeps only what some reaction asks, and none of them is that aggregate's
//! state: the workflow never decides with another aggregate's rules. A stream with no events is an
//! aggregate that does not exist.

use billing::{Payment, PaymentEvent};
use fulfillment::{Inventory, InventoryEvent, Shipment, ShipmentEvent};
use process_manager::{PortError, WorkflowPort};
use sales::{Order, OrderEvent};
use shared_kernel::Address;
use uuid::Uuid;

pub(super) use crate::SKU_TO_INVENTORY_ID;

#[derive(Debug)]
pub(super) struct OrderFacts {
    /// In the order they were added; a removed line leaves the list.
    pub(super) lines: Vec<OrderLine>,
    pub(super) shipping_address: Option<Address>,
    pub(super) cancelled: bool,
}

#[derive(Debug)]
pub(super) struct OrderLine {
    pub(super) line_id: Uuid,
    pub(super) sku: String,
    pub(super) quantity: i32,
}

pub(super) async fn read_order(
    port: &mut impl WorkflowPort,
    order_id: Uuid,
) -> Result<Option<OrderFacts>, PortError> {
    let history = port.history::<Order>(order_id).await?;
    if history.is_empty() {
        return Ok(None);
    }
    let mut facts = OrderFacts {
        lines: Vec::new(),
        shipping_address: None,
        cancelled: false,
    };
    for event in history {
        match event {
            OrderEvent::OrderLineAdded(added) => facts.lines.push(OrderLine {
                line_id: added.line_id,
                sku: added.sku,
                quantity: added.quantity,
            }),
            OrderEvent::OrderLineRemoved(removed) => {
                facts.lines.retain(|line| line.line_id != removed.line_id);
            }
            OrderEvent::ShippingAddressSet(set) => {
                facts.shipping_address = Some(set.shipping_address)
            }
            OrderEvent::OrderCancelled(_) => facts.cancelled = true,
            OrderEvent::OrderDrafted(_)
            | OrderEvent::OrderPlaced(_)
            | OrderEvent::OrderShipped(_)
            | OrderEvent::OrderCompleted(_) => {}
        }
    }
    Ok(Some(facts))
}

#[derive(Debug)]
pub(super) struct PaymentFacts {
    /// A captured, voided or refunded payment is no longer authorized.
    pub(super) authorized: bool,
}

pub(super) async fn read_payment(
    port: &mut impl WorkflowPort,
    payment_id: Uuid,
) -> Result<Option<PaymentFacts>, PortError> {
    let history = port.history::<Payment>(payment_id).await?;
    if history.is_empty() {
        return Ok(None);
    }
    let mut facts = PaymentFacts { authorized: false };
    for event in history {
        facts.authorized = match event {
            PaymentEvent::PaymentAuthorized(_) => true,
            PaymentEvent::PaymentCaptured(_)
            | PaymentEvent::PaymentVoided(_)
            | PaymentEvent::PaymentRefunded(_) => false,
        };
    }
    Ok(Some(facts))
}

#[derive(Debug)]
pub(super) struct ShipmentFacts {
    pub(super) order_id: Uuid,
    /// False once the shipment is dispatched, delivered or returned.
    pub(super) still_scheduled: bool,
}

/// `None` for a shipment with no history. A history the Shipment's own replay refuses, one that
/// never scheduled it among them, never reaches the fold: the port fails the delivery with it.
pub(super) async fn read_shipment(
    port: &mut impl WorkflowPort,
    shipment_id: Uuid,
) -> Result<Option<ShipmentFacts>, PortError> {
    let mut order_id = None;
    let mut still_scheduled = true;
    for event in port.history::<Shipment>(shipment_id).await? {
        match event {
            ShipmentEvent::ShipmentScheduled(scheduled) => order_id = Some(scheduled.order_id),
            ShipmentEvent::ShipmentDispatched(_)
            | ShipmentEvent::ShipmentDelivered(_)
            | ShipmentEvent::ShipmentReturned(_) => still_scheduled = false,
        }
    }
    Ok(order_id.map(|order_id| ShipmentFacts {
        order_id,
        still_scheduled,
    }))
}

/// A reservation an inventory still holds for one order line.
#[derive(Debug)]
pub(super) struct HeldReservation {
    pub(super) sku: String,
    pub(super) quantity: i32,
}

/// The reservation the inventory holds for this order and line, if any. Inventory keys its
/// reservations by line: a later reservation of a line replaces the earlier one, and a release
/// removes the line's reservation.
pub(super) async fn reservation_held(
    port: &mut impl WorkflowPort,
    inventory_id: Uuid,
    order_id: Uuid,
    line_id: Uuid,
) -> Result<Option<HeldReservation>, PortError> {
    let mut held = None;
    for event in port.history::<Inventory>(inventory_id).await? {
        match event {
            InventoryEvent::InventoryReserved(reserved) => {
                if reserved.line_id == line_id {
                    held = Some(reserved);
                }
            }
            InventoryEvent::InventoryReleased(released) => {
                if released.line_id == line_id {
                    held = None;
                }
            }
            InventoryEvent::InventoryCreated(_) | InventoryEvent::InventoryAdjusted(_) => {}
        }
    }
    Ok(held
        .filter(|reserved| reserved.order_id == order_id)
        .map(|reserved| HeldReservation {
            sku: reserved.sku,
            quantity: reserved.quantity,
        }))
}
