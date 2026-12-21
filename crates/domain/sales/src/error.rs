//! The rules an order command can break. Each variant is one rule with a stable code; the
//! messages match the C# `DomainException` text word for word.

use std::fmt;

use kernel::DomainError;
use shared_kernel::{InputError, MoneyError};
use uuid::Uuid;

use crate::order::OrderStatus;

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum OrderError {
    #[error("Order must be created before it can be changed.")]
    NotCreated,
    #[error("Order {order_id} is already drafted.")]
    AlreadyDrafted { order_id: Uuid },
    #[error("Cannot {action} order {order_id}: order is {status}.")]
    NotDraft {
        action: DraftAction,
        order_id: Uuid,
        status: OrderStatus,
    },
    #[error("Cannot add line {line_id}: quantity must be positive.")]
    QuantityNotPositive { line_id: Uuid },
    #[error("Line {line_id} already exists on order {order_id}.")]
    DuplicateLine { line_id: Uuid, order_id: Uuid },
    #[error("Unit price must not be negative.")]
    NegativeUnitPrice,
    #[error("Order line currency must be USD.")]
    CurrencyNotUsd,
    #[error("Line {line_id} not found on order {order_id}.")]
    LineNotFound { line_id: Uuid, order_id: Uuid },
    #[error("Cannot place order {order_id}: no lines.")]
    NoLines { order_id: Uuid },
    #[error("Cannot place order {order_id}: shipping address not set.")]
    ShippingAddressMissing { order_id: Uuid },
    #[error("Cannot cancel order {order_id}: already cancelled.")]
    AlreadyCancelled { order_id: Uuid },
    #[error("Cannot cancel order {order_id}: already shipped.")]
    AlreadyShipped { order_id: Uuid },
    #[error("Cannot cancel order {order_id}: already completed.")]
    AlreadyCompleted { order_id: Uuid },
    #[error("Cannot ship order {order_id}: order is {status}.")]
    NotPlaced { order_id: Uuid, status: OrderStatus },
    #[error("Cannot complete order {order_id}: order is {status}.")]
    CannotComplete { order_id: Uuid, status: OrderStatus },
    #[error(transparent)]
    Input(#[from] InputError),
    #[error(transparent)]
    Money(#[from] MoneyError),
}

impl DomainError for OrderError {
    fn code(&self) -> &'static str {
        match self {
            Self::NotCreated => "not_created",
            Self::AlreadyDrafted { .. } => "already_drafted",
            Self::NotDraft { .. } => "not_draft",
            Self::QuantityNotPositive { .. } => "quantity_not_positive",
            Self::DuplicateLine { .. } => "duplicate_line",
            Self::NegativeUnitPrice => "negative_unit_price",
            Self::CurrencyNotUsd => "currency_not_usd",
            Self::LineNotFound { .. } => "line_not_found",
            Self::NoLines { .. } => "no_lines",
            Self::ShippingAddressMissing { .. } => "shipping_address_missing",
            Self::AlreadyCancelled { .. } => "already_cancelled",
            Self::AlreadyShipped { .. } => "already_shipped",
            Self::AlreadyCompleted { .. } => "already_completed",
            Self::NotPlaced { .. } => "not_placed",
            Self::CannotComplete { .. } => "cannot_complete",
            Self::Input(error) => error.code(),
            Self::Money(error) => error.code(),
        }
    }
}

/// The change a draft-only rule refused, as the message names it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DraftAction {
    AddLine,
    RemoveLine,
    SetShippingAddress,
    Place,
}

impl fmt::Display for DraftAction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::AddLine => "add line to",
            Self::RemoveLine => "remove line from",
            Self::SetShippingAddress => "set shipping address on",
            Self::Place => "place",
        })
    }
}
