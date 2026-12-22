//! The requests a shipment accepts. Names and fields match the C# command records in the
//! snake_case form C# uses when it stores a command, as its delay queue does.
//!
//! Unknown fields are refused: a request that carries a field the command does not have was
//! written against a different contract, and guessing at its meaning is worse than saying so.

use kernel::codec::{decode_command, encode_command, hyphenated};
use kernel::{CodecError, Command, CommandBody};
use serde::{Deserialize, Serialize};
use shared_kernel::Address;
use uuid::Uuid;

use super::events::ShipmentLine;

/// Every command the Shipment aggregate decides on.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ShipmentCommand {
    ScheduleShipment(ScheduleShipment),
    DispatchShipment(DispatchShipment),
    DeliverShipment(DeliverShipment),
    ReturnShipment(ReturnShipment),
}

/// Sent by the order fulfillment process manager, never by a person, once every line is reserved
/// and the payment is authorized.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScheduleShipment {
    #[serde(deserialize_with = "hyphenated")]
    pub shipment_id: Uuid,
    #[serde(deserialize_with = "hyphenated")]
    pub order_id: Uuid,
    pub destination: Address,
    pub lines: Vec<ShipmentLine>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DispatchShipment {
    #[serde(deserialize_with = "hyphenated")]
    pub shipment_id: Uuid,
    pub carrier_reference: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeliverShipment {
    #[serde(deserialize_with = "hyphenated")]
    pub shipment_id: Uuid,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReturnShipment {
    #[serde(deserialize_with = "hyphenated")]
    pub shipment_id: Uuid,
    pub reason: String,
}

impl Command for ShipmentCommand {
    const TYPE_NAMESPACE: &'static str = "EventSourcingCqrs.Application.Commands.Fulfillment";

    const COMMAND_TYPES: &'static [&'static str] = &[
        "ScheduleShipment",
        "DispatchShipment",
        "DeliverShipment",
        "ReturnShipment",
    ];

    fn command_type(&self) -> &'static str {
        match self {
            Self::ScheduleShipment(_) => "ScheduleShipment",
            Self::DispatchShipment(_) => "DispatchShipment",
            Self::DeliverShipment(_) => "DeliverShipment",
            Self::ReturnShipment(_) => "ReturnShipment",
        }
    }

    fn aggregate_id(&self) -> Uuid {
        match self {
            Self::ScheduleShipment(command) => command.shipment_id,
            Self::DispatchShipment(command) => command.shipment_id,
            Self::DeliverShipment(command) => command.shipment_id,
            Self::ReturnShipment(command) => command.shipment_id,
        }
    }

    fn decode(command_type: &str, payload: impl CommandBody) -> Result<Self, CodecError> {
        let command = match command_type {
            "ScheduleShipment" => Self::ScheduleShipment(decode_command(command_type, payload)?),
            "DispatchShipment" => Self::DispatchShipment(decode_command(command_type, payload)?),
            "DeliverShipment" => Self::DeliverShipment(decode_command(command_type, payload)?),
            "ReturnShipment" => Self::ReturnShipment(decode_command(command_type, payload)?),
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
            Self::ScheduleShipment(command) => encode_command("ScheduleShipment", command),
            Self::DispatchShipment(command) => encode_command("DispatchShipment", command),
            Self::DeliverShipment(command) => encode_command("DeliverShipment", command),
            Self::ReturnShipment(command) => encode_command("ReturnShipment", command),
        }
    }
}
