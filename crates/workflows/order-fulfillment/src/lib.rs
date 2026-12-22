//! The order fulfillment process manager. Pattern from Chapter 10.
//!
//! The behavior is specified in `specs/workflows/order-fulfillment.scenarios.json` and
//! `specs/workflows/model.md`.

mod error;
mod events;
mod messages;
mod order_fulfillment;

pub use error::OrderFulfillmentError;
pub use events::{
    InventoryReservationsCompleted, OrderFulfillmentCancellationStarted, OrderFulfillmentCompleted,
    OrderFulfillmentEvent, OrderFulfillmentOutcome, OrderFulfillmentStarted,
    PaymentAuthorizationRecorded, PaymentVoidRequested, ReservationFailed, ReservationReleased,
    ReservationSucceeded, ShipmentDeliveryRecorded, ShipmentDispatchRecorded,
    ShipmentSchedulingRequested,
};
pub use messages::{
    OrderFulfillmentMessage, TimeoutAwaitingDispatchForOrder, TimeoutAwaitingPaymentForOrder,
};
pub use order_fulfillment::OrderFulfillment;

/// The lookup table a projection keeps from a SKU, as written on the order line, to the inventory
/// that holds it. A host answers [`process_manager::WorkflowPort::look_up`] for it.
pub const SKU_TO_INVENTORY_ID: &str = "sku_to_inventory_id";
