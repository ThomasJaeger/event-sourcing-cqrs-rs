//! The Billing bounded context: a payment is authorized for an order, then captured and
//! refunded, or voided before any money moves. One aggregate, Payment.
//!
//! The behavior is specified in `specs/billing/payment.scenarios.json` and
//! `specs/billing/model.md`. The specification is the acceptance test: `tests/specification.rs`
//! runs every scenario in it.

mod commands;
mod error;
mod events;
mod payment;

pub use commands::{AuthorizePayment, CapturePayment, PaymentCommand, RefundPayment, VoidPayment};
pub use error::{PaymentAction, PaymentError};
pub use events::{
    PaymentAuthorized, PaymentCaptured, PaymentEvent, PaymentRefunded, PaymentVoided,
};
pub use payment::{Payment, PaymentStatus};
