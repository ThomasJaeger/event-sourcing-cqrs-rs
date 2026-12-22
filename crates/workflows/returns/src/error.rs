//! Why a delivery to the return workflow failed. A failed delivery is delivered again. A step that
//! fails for a business reason is not an error: it leaves the return stuck, for a person.

use kernel::UnexpectedEvent;
use process_manager::{InvalidKey, PortError};
use uuid::Uuid;

#[derive(Debug, thiserror::Error)]
pub enum ReturnError {
    /// The returned shipment has no history to say which order it belongs to.
    #[error("Shipment {shipment_id} not found handling ShipmentReturned.")]
    ShipmentNotFound { shipment_id: Uuid },
    /// A write conflict on a restock, which the redelivery retries, or a failure of the store, a
    /// lookup table or the command pipeline. It keeps the port's own text.
    #[error(transparent)]
    Port(#[from] PortError),
    #[error(transparent)]
    Key(#[from] InvalidKey),
    /// An event that cannot follow the state before it: in the shipment's history, which only a
    /// defective writer produces, or recorded by the return out of turn.
    #[error(transparent)]
    UnexpectedEvent(#[from] UnexpectedEvent),
}
