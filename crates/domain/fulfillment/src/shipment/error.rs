//! The rules a shipment command can break. Each variant is one rule with a stable code, and each
//! message is the specification's text word for word.
//!
//! The required-text rule has two halves. Dispatch and return word their own refusal of blank
//! text, so two variants carry the code `blank_text`. The destination and the line SKUs use the
//! shared kernel's wording for both halves, and so does every refusal of a NUL character.

use kernel::DomainError;
use shared_kernel::InputError;
use uuid::Uuid;

use super::ShipmentStatus;

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ShipmentError {
    #[error("Shipment must be created before it can be changed.")]
    NotCreated,
    #[error("Shipment {shipment_id} is already scheduled.")]
    AlreadyScheduled { shipment_id: Uuid },
    #[error("Cannot schedule shipment: at least one line is required.")]
    NoLines,
    #[error("Shipment lines require a positive quantity.")]
    QuantityNotPositive,
    #[error("Shipment lines must be distinct lines of the same order.")]
    ForeignOrDuplicateLine,
    #[error("Cannot dispatch shipment {shipment_id}: shipment is {status}.")]
    CannotDispatch {
        shipment_id: Uuid,
        status: ShipmentStatus,
    },
    #[error("Cannot dispatch shipment {shipment_id}: carrier reference must be non-empty.")]
    BlankCarrierReference { shipment_id: Uuid },
    #[error("Cannot deliver shipment {shipment_id}: shipment is {status}.")]
    CannotDeliver {
        shipment_id: Uuid,
        status: ShipmentStatus,
    },
    #[error("Cannot return shipment {shipment_id}: shipment is {status}.")]
    CannotReturn {
        shipment_id: Uuid,
        status: ShipmentStatus,
    },
    #[error("Cannot return shipment {shipment_id}: reason must be non-empty.")]
    BlankReturnReason { shipment_id: Uuid },
    #[error(transparent)]
    Input(#[from] InputError),
}

impl DomainError for ShipmentError {
    fn code(&self) -> &'static str {
        match self {
            Self::NotCreated => "not_created",
            Self::AlreadyScheduled { .. } => "already_scheduled",
            Self::NoLines => "no_lines",
            Self::QuantityNotPositive => "quantity_not_positive",
            Self::ForeignOrDuplicateLine => "foreign_or_duplicate_line",
            Self::CannotDispatch { .. } => "cannot_dispatch",
            Self::CannotDeliver { .. } => "cannot_deliver",
            Self::CannotReturn { .. } => "cannot_return",
            Self::BlankCarrierReference { .. } | Self::BlankReturnReason { .. } => "blank_text",
            Self::Input(error) => error.code(),
        }
    }
}
