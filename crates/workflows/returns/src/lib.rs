//! The return process manager. Pattern from Chapter 10.
//!
//! When a delivered shipment comes back, the workflow restocks every returned line at the
//! inventory that holds its SKU and then voids the order's payment. It has no compensation: a
//! step that fails halts the return at Stuck, with a reason for the person who resolves it.
//!
//! The behavior is specified in `specs/workflows/return.scenarios.json` and
//! `specs/workflows/model.md`. The specification is the acceptance test:
//! `tests/specification.rs` runs every scenario in it.

mod error;
mod events;
mod messages;
mod restock;
mod return_workflow;
mod shipment;

pub use error::ReturnError;
pub use events::{
    InventoryRestockRecorded, PaymentVoidRecorded, ReturnEvent, ReturnProcessingCompleted,
    ReturnProcessingStarted, ReturnProcessingStuck,
};
pub use messages::ReturnMessage;
pub use return_workflow::ReturnWorkflow;

/// The lookup table a projection keeps from a SKU to the inventory that holds it, where a
/// returned line goes back on the shelf. A host answers
/// [`process_manager::WorkflowPort::look_up`] for it.
pub const SKU_TO_INVENTORY_ID: &str = "sku_to_inventory_id";

/// The lookup table a projection keeps from an order to the payment authorized for it, keyed by
/// the order id in its hyphenated form.
pub const ORDER_ID_TO_PAYMENT_ID: &str = "order_id_to_payment_id";
