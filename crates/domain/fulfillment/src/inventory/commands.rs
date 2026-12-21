//! The requests an inventory accepts. Names and fields match the C# command records in the
//! snake_case form C# uses when it stores a command, as its delay queue does.
//!
//! Unknown fields are refused: a request that carries a field the command does not have was
//! written against a different contract, and guessing at its meaning is worse than saying so.

use kernel::codec::decode_command;
use kernel::{CodecError, Command};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Every command the Inventory aggregate decides on.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InventoryCommand {
    CreateInventory(CreateInventory),
    AdjustInventory(AdjustInventory),
    ReserveInventory(ReserveInventory),
    ReleaseInventory(ReleaseInventory),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateInventory {
    pub inventory_id: Uuid,
    pub sku: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AdjustInventory {
    pub inventory_id: Uuid,
    pub quantity_delta: i32,
    pub reason: String,
}

/// Sent by the order fulfillment process manager, never by a person: one per line of a placed
/// order.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReserveInventory {
    pub inventory_id: Uuid,
    pub order_id: Uuid,
    pub line_id: Uuid,
    pub quantity: i32,
}

/// Sent by the order fulfillment process manager, never by a person, when an order fails or is
/// cancelled. A line holds at most one active reservation, so the line alone says which one to
/// release.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReleaseInventory {
    pub inventory_id: Uuid,
    pub line_id: Uuid,
    pub reason: String,
}

impl Command for InventoryCommand {
    const COMMAND_TYPES: &'static [&'static str] = &[
        "CreateInventory",
        "AdjustInventory",
        "ReserveInventory",
        "ReleaseInventory",
    ];

    fn command_type(&self) -> &'static str {
        match self {
            Self::CreateInventory(_) => "CreateInventory",
            Self::AdjustInventory(_) => "AdjustInventory",
            Self::ReserveInventory(_) => "ReserveInventory",
            Self::ReleaseInventory(_) => "ReleaseInventory",
        }
    }

    fn aggregate_id(&self) -> Uuid {
        match self {
            Self::CreateInventory(command) => command.inventory_id,
            Self::AdjustInventory(command) => command.inventory_id,
            Self::ReserveInventory(command) => command.inventory_id,
            Self::ReleaseInventory(command) => command.inventory_id,
        }
    }

    fn decode(command_type: &str, payload: &str) -> Result<Self, CodecError> {
        let command = match command_type {
            "CreateInventory" => Self::CreateInventory(decode_command(command_type, payload)?),
            "AdjustInventory" => Self::AdjustInventory(decode_command(command_type, payload)?),
            "ReserveInventory" => Self::ReserveInventory(decode_command(command_type, payload)?),
            "ReleaseInventory" => Self::ReleaseInventory(decode_command(command_type, payload)?),
            _ => {
                return Err(CodecError::UnknownCommandType {
                    command_type: command_type.to_owned(),
                });
            }
        };
        Ok(command)
    }
}
