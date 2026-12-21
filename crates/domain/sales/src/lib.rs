//! The Sales bounded context: customers draft orders, fill them, and place them; fulfillment
//! ships and completes them. One aggregate, Order.
//!
//! The behavior is specified in `specs/sales/order.scenarios.json` and `specs/sales/model.md`.
//! The specification is the acceptance test: `tests/specification.rs` runs every scenario in it.

mod commands;
mod error;
mod events;
mod order;

pub use commands::{
    AddOrderLine, CancelOrder, DraftOrder, MarkOrderCompleted, OrderCommand, PlaceOrder,
    RemoveOrderLine, SetOrderShippingAddress, ShipOrder,
};
pub use error::{DraftAction, OrderError};
pub use events::{
    OrderCancelled, OrderCompleted, OrderDrafted, OrderEvent, OrderLineAdded, OrderLineRemoved,
    OrderPlaced, OrderShipped, ShippingAddressSet,
};
pub use order::{Order, OrderStatus};
