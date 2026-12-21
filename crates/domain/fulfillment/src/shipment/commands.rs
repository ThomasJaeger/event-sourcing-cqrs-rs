//! The requests a shipment accepts. Names and fields match the C# command records in the
//! snake_case form C# uses when it stores a command, as its delay queue does.
//!
//! Unknown fields are refused: a request that carries a field the command does not have was
//! written against a different contract, and guessing at its meaning is worse than saying so.

use kernel::codec::decode_command;
use kernel::{CodecError, Command};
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
    pub shipment_id: Uuid,
    pub order_id: Uuid,
    pub destination: Address,
    pub lines: Vec<ShipmentLine>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DispatchShipment {
    pub shipment_id: Uuid,
    pub carrier_reference: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeliverShipment {
    pub shipment_id: Uuid,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReturnShipment {
    pub shipment_id: Uuid,
    pub reason: String,
}

impl Command for ShipmentCommand {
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

    fn decode(command_type: &str, payload: &str) -> Result<Self, CodecError> {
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
}
