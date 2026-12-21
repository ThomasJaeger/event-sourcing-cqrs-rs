//! The requests a payment accepts. Names and fields match the C# commands in the snake_case form
//! C# uses when it stores a command, as its delay queue does.
//!
//! Unknown fields are refused: a request that carries a field the command does not have was
//! written against a different contract, and guessing at its meaning is worse than saying so.

use kernel::codec::decode_command;
use kernel::{CodecError, Command};
use serde::{Deserialize, Serialize};
use shared_kernel::Money;
use uuid::Uuid;

/// Every command the Payment aggregate decides on.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PaymentCommand {
    AuthorizePayment(AuthorizePayment),
    CapturePayment(CapturePayment),
    RefundPayment(RefundPayment),
    VoidPayment(VoidPayment),
}

/// Sent by the order fulfillment process manager when an order is placed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AuthorizePayment {
    pub payment_id: Uuid,
    pub order_id: Uuid,
    pub amount: Money,
    pub payment_method_reference: String,
}

/// Carries no amount: a capture takes the whole authorization.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CapturePayment {
    pub payment_id: Uuid,
}

/// Carries no amount: a refund returns everything the capture took.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RefundPayment {
    pub payment_id: Uuid,
    pub reason: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VoidPayment {
    pub payment_id: Uuid,
    pub reason: String,
}

impl Command for PaymentCommand {
    const COMMAND_TYPES: &'static [&'static str] = &[
        "AuthorizePayment",
        "CapturePayment",
        "RefundPayment",
        "VoidPayment",
    ];

    fn command_type(&self) -> &'static str {
        match self {
            Self::AuthorizePayment(_) => "AuthorizePayment",
            Self::CapturePayment(_) => "CapturePayment",
            Self::RefundPayment(_) => "RefundPayment",
            Self::VoidPayment(_) => "VoidPayment",
        }
    }

    fn aggregate_id(&self) -> Uuid {
        match self {
            Self::AuthorizePayment(command) => command.payment_id,
            Self::CapturePayment(command) => command.payment_id,
            Self::RefundPayment(command) => command.payment_id,
            Self::VoidPayment(command) => command.payment_id,
        }
    }

    fn decode(command_type: &str, payload: &str) -> Result<Self, CodecError> {
        let command = match command_type {
            "AuthorizePayment" => Self::AuthorizePayment(decode_command(command_type, payload)?),
            "CapturePayment" => Self::CapturePayment(decode_command(command_type, payload)?),
            "RefundPayment" => Self::RefundPayment(decode_command(command_type, payload)?),
            "VoidPayment" => Self::VoidPayment(decode_command(command_type, payload)?),
            _ => {
                return Err(CodecError::UnknownCommandType {
                    command_type: command_type.to_owned(),
                });
            }
        };
        Ok(command)
    }
}
