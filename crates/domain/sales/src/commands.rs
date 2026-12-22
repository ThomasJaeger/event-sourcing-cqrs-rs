//! The requests an order accepts. Names and fields match the C# command records in the snake_case
//! form C# uses when it stores a command, as its delay queue does. The C# HTTP API reads the same
//! records in camelCase; a Rust host chooses its request naming when one exists.
//!
//! Unknown fields are refused: a request that carries a field the command does not have was
//! written against a different contract, and guessing at its meaning is worse than saying so.

use kernel::codec::{decode_command, encode_command, hyphenated};
use kernel::{CodecError, Command, CommandBody};
use serde::{Deserialize, Serialize};
use shared_kernel::{Address, Money};
use uuid::Uuid;

/// Every command the Order aggregate decides on.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OrderCommand {
    DraftOrder(DraftOrder),
    AddOrderLine(AddOrderLine),
    RemoveOrderLine(RemoveOrderLine),
    SetOrderShippingAddress(SetOrderShippingAddress),
    PlaceOrder(PlaceOrder),
    CancelOrder(CancelOrder),
    ShipOrder(ShipOrder),
    MarkOrderCompleted(MarkOrderCompleted),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DraftOrder {
    #[serde(deserialize_with = "hyphenated")]
    pub order_id: Uuid,
    #[serde(deserialize_with = "hyphenated")]
    pub customer_id: Uuid,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AddOrderLine {
    #[serde(deserialize_with = "hyphenated")]
    pub order_id: Uuid,
    #[serde(deserialize_with = "hyphenated")]
    pub line_id: Uuid,
    pub sku: String,
    pub quantity: i32,
    pub unit_price: Money,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoveOrderLine {
    #[serde(deserialize_with = "hyphenated")]
    pub order_id: Uuid,
    #[serde(deserialize_with = "hyphenated")]
    pub line_id: Uuid,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SetOrderShippingAddress {
    #[serde(deserialize_with = "hyphenated")]
    pub order_id: Uuid,
    pub shipping_address: Address,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlaceOrder {
    #[serde(deserialize_with = "hyphenated")]
    pub order_id: Uuid,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CancelOrder {
    #[serde(deserialize_with = "hyphenated")]
    pub order_id: Uuid,
    pub reason: String,
    #[serde(deserialize_with = "hyphenated")]
    pub issued_by_user_id: Uuid,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ShipOrder {
    #[serde(deserialize_with = "hyphenated")]
    pub order_id: Uuid,
    pub carrier: String,
    pub tracking_number: String,
}

/// Sent by the order fulfillment process manager when the shipment is delivered.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarkOrderCompleted {
    #[serde(deserialize_with = "hyphenated")]
    pub order_id: Uuid,
}

impl Command for OrderCommand {
    const TYPE_NAMESPACE: &'static str = "EventSourcingCqrs.Application.Commands.Sales";

    const COMMAND_TYPES: &'static [&'static str] = &[
        "DraftOrder",
        "AddOrderLine",
        "RemoveOrderLine",
        "SetOrderShippingAddress",
        "PlaceOrder",
        "CancelOrder",
        "ShipOrder",
        "MarkOrderCompleted",
    ];

    fn command_type(&self) -> &'static str {
        match self {
            Self::DraftOrder(_) => "DraftOrder",
            Self::AddOrderLine(_) => "AddOrderLine",
            Self::RemoveOrderLine(_) => "RemoveOrderLine",
            Self::SetOrderShippingAddress(_) => "SetOrderShippingAddress",
            Self::PlaceOrder(_) => "PlaceOrder",
            Self::CancelOrder(_) => "CancelOrder",
            Self::ShipOrder(_) => "ShipOrder",
            Self::MarkOrderCompleted(_) => "MarkOrderCompleted",
        }
    }

    fn aggregate_id(&self) -> Uuid {
        match self {
            Self::DraftOrder(command) => command.order_id,
            Self::AddOrderLine(command) => command.order_id,
            Self::RemoveOrderLine(command) => command.order_id,
            Self::SetOrderShippingAddress(command) => command.order_id,
            Self::PlaceOrder(command) => command.order_id,
            Self::CancelOrder(command) => command.order_id,
            Self::ShipOrder(command) => command.order_id,
            Self::MarkOrderCompleted(command) => command.order_id,
        }
    }

    fn decode(command_type: &str, payload: impl CommandBody) -> Result<Self, CodecError> {
        let command = match command_type {
            "DraftOrder" => Self::DraftOrder(decode_command(command_type, payload)?),
            "AddOrderLine" => Self::AddOrderLine(decode_command(command_type, payload)?),
            "RemoveOrderLine" => Self::RemoveOrderLine(decode_command(command_type, payload)?),
            "SetOrderShippingAddress" => {
                Self::SetOrderShippingAddress(decode_command(command_type, payload)?)
            }
            "PlaceOrder" => Self::PlaceOrder(decode_command(command_type, payload)?),
            "CancelOrder" => Self::CancelOrder(decode_command(command_type, payload)?),
            "ShipOrder" => Self::ShipOrder(decode_command(command_type, payload)?),
            "MarkOrderCompleted" => {
                Self::MarkOrderCompleted(decode_command(command_type, payload)?)
            }
            _ => {
                return Err(CodecError::UnknownCommandType {
                    command_type: command_type.to_owned(),
                });
            }
        };
        Ok(command)
    }

    fn encode(&self) -> Result<String, CodecError> {
        match self {
            Self::DraftOrder(command) => encode_command("DraftOrder", command),
            Self::AddOrderLine(command) => encode_command("AddOrderLine", command),
            Self::RemoveOrderLine(command) => encode_command("RemoveOrderLine", command),
            Self::SetOrderShippingAddress(command) => {
                encode_command("SetOrderShippingAddress", command)
            }
            Self::PlaceOrder(command) => encode_command("PlaceOrder", command),
            Self::CancelOrder(command) => encode_command("CancelOrder", command),
            Self::ShipOrder(command) => encode_command("ShipOrder", command),
            Self::MarkOrderCompleted(command) => encode_command("MarkOrderCompleted", command),
        }
    }
}
