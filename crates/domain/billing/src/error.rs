//! The rules a payment command can break. Each variant is one rule with a stable code, and the
//! messages are the specification's, word for word.

use std::fmt;

use kernel::DomainError;
use shared_kernel::InputError;
use uuid::Uuid;

use crate::payment::PaymentStatus;

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum PaymentError {
    #[error("Payment must be created before it can be changed.")]
    NotCreated,
    #[error("Payment {payment_id} is already authorized.")]
    AlreadyAuthorized { payment_id: Uuid },
    #[error("Cannot authorize payment {payment_id}: amount must be strictly positive.")]
    AmountNotPositive { payment_id: Uuid },
    #[error("Cannot {action} payment {payment_id}: {} must be non-empty.", .action.text_name())]
    BlankText {
        action: PaymentAction,
        payment_id: Uuid,
    },
    #[error("Cannot capture payment {payment_id}: payment is {status}.")]
    CannotCapture {
        payment_id: Uuid,
        status: PaymentStatus,
    },
    #[error("Cannot refund payment {payment_id}: payment is {status}.")]
    CannotRefund {
        payment_id: Uuid,
        status: PaymentStatus,
    },
    #[error("Cannot void payment {payment_id}: payment is {status}.")]
    CannotVoid {
        payment_id: Uuid,
        status: PaymentStatus,
    },
    #[error(transparent)]
    Input(#[from] InputError),
}

impl DomainError for PaymentError {
    fn code(&self) -> &'static str {
        match self {
            Self::NotCreated => "not_created",
            Self::AlreadyAuthorized { .. } => "already_authorized",
            Self::AmountNotPositive { .. } => "amount_not_positive",
            Self::BlankText { .. } => "blank_text",
            Self::CannotCapture { .. } => "cannot_capture",
            Self::CannotRefund { .. } => "cannot_refund",
            Self::CannotVoid { .. } => "cannot_void",
            Self::Input(error) => error.code(),
        }
    }
}

/// A command that carries required text, as its rejections name the command and the text. Each
/// has exactly one such field.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PaymentAction {
    Authorize,
    Refund,
    Void,
}

impl PaymentAction {
    // The blank rejection names the text after the payment it belongs to.
    fn text_name(self) -> &'static str {
        match self {
            Self::Authorize => "payment method reference",
            Self::Refund | Self::Void => "reason",
        }
    }

    // The NUL rejection is the shared rule, which names the text on its own.
    pub(crate) fn text_field(self) -> &'static str {
        match self {
            Self::Authorize => "Payment method reference",
            Self::Refund => "Refund reason",
            Self::Void => "Void reason",
        }
    }
}

impl fmt::Display for PaymentAction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Authorize => "authorize",
            Self::Refund => "refund",
            Self::Void => "void",
        })
    }
}
