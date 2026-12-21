//! The rules an inventory command can break. Each variant is one rule with a stable code, and each
//! message is the specification's text word for word.
//!
//! The required-text rule has two halves. Each command words its own refusal of blank text, so
//! three variants share the code `blank_text`. The refusal of a NUL character is worded the same
//! way everywhere and comes from the shared kernel.

use kernel::DomainError;
use shared_kernel::InputError;
use uuid::Uuid;

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum InventoryError {
    #[error("Inventory must be created before it can be changed.")]
    NotCreated,
    #[error("Inventory {inventory_id} is already created.")]
    AlreadyCreated { inventory_id: Uuid },
    #[error("Cannot create inventory: SKU must be non-empty.")]
    BlankSku,
    #[error("Cannot adjust inventory {sku}: delta must be non-zero.")]
    ZeroAdjustment { sku: String },
    #[error("Cannot adjust inventory {sku}: reason must be non-empty.")]
    BlankAdjustmentReason { sku: String },
    #[error("Inventory quantity exceeds the supported range.")]
    QuantityOutOfRange,
    #[error(
        "Cannot adjust inventory {sku} by {quantity_delta}: would make available stock negative."
    )]
    AdjustmentExceedsAvailable { sku: String, quantity_delta: i32 },
    #[error("Cannot reserve from inventory {sku}: quantity must be positive.")]
    QuantityNotPositive { sku: String },
    #[error(
        "Cannot reserve from inventory {sku}: line {line_id} already has an active reservation."
    )]
    LineAlreadyReserved { sku: String, line_id: Uuid },
    #[error(
        "Cannot reserve {quantity} units of {sku} for line {line_id}: only {available} available."
    )]
    InsufficientStock {
        quantity: i32,
        sku: String,
        line_id: Uuid,
        available: i64,
    },
    #[error("Cannot release reservation from inventory {sku}: reason must be non-empty.")]
    BlankReleaseReason { sku: String },
    #[error(
        "Cannot release reservation from inventory {sku}: line {line_id} has no active reservation."
    )]
    NoActiveReservation { sku: String, line_id: Uuid },
    #[error(transparent)]
    Input(#[from] InputError),
}

impl DomainError for InventoryError {
    fn code(&self) -> &'static str {
        match self {
            Self::NotCreated => "not_created",
            Self::AlreadyCreated { .. } => "already_created",
            Self::BlankSku
            | Self::BlankAdjustmentReason { .. }
            | Self::BlankReleaseReason { .. } => "blank_text",
            Self::ZeroAdjustment { .. } => "zero_adjustment",
            Self::QuantityOutOfRange => "quantity_out_of_range",
            Self::AdjustmentExceedsAvailable { .. } => "adjustment_exceeds_available",
            Self::QuantityNotPositive { .. } => "quantity_not_positive",
            Self::LineAlreadyReserved { .. } => "line_already_reserved",
            Self::InsufficientStock { .. } => "insufficient_stock",
            Self::NoActiveReservation { .. } => "no_active_reservation",
            Self::Input(error) => error.code(),
        }
    }
}
