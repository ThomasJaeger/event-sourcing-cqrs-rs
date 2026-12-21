//! The Fulfillment bounded context: inventories hold stock per SKU and the reservations against
//! it, and shipments carry an order's reserved lines to the customer. Two aggregates, Inventory
//! and Shipment.
//!
//! The behavior is specified in `specs/fulfillment/inventory.scenarios.json`,
//! `specs/fulfillment/shipment.scenarios.json`, and `specs/fulfillment/model.md`.

mod inventory;
mod shipment;

use kernel::{Aggregate, CodecError, EventCodec, UnexpectedEvent};

pub use inventory::{
    AdjustInventory, CreateInventory, Inventory, InventoryAdjusted, InventoryCommand,
    InventoryCreated, InventoryError, InventoryEvent, InventoryReleased, InventoryReserved,
    ReleaseInventory, ReserveInventory,
};
pub use shipment::{
    DeliverShipment, DispatchShipment, ReturnShipment, ScheduleShipment, Shipment, ShipmentCommand,
    ShipmentDelivered, ShipmentDispatched, ShipmentError, ShipmentEvent, ShipmentLine,
    ShipmentReturned, ShipmentScheduled, ShipmentStatus,
};

fn unexpected<A: Aggregate>(event: &A::Event, reason: &'static str) -> UnexpectedEvent {
    UnexpectedEvent {
        aggregate: A::NAME,
        event_type: event.event_type(),
        reason,
    }
}

// An unknown version of a known event means this build is older than the history it reads; an
// unknown name means the stream is not this aggregate's at all. The two get different fixes, so
// the error says which.
fn unknown_event<E: EventCodec>(event_type: &str, version: u16) -> CodecError {
    match E::current_version(event_type) {
        Some(_) => CodecError::UnknownSchemaVersion {
            event_type: event_type.to_owned(),
            version,
        },
        None => CodecError::UnknownEventType {
            event_type: event_type.to_owned(),
        },
    }
}
