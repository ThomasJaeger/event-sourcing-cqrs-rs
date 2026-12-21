//! The facts an inventory records. Storage names, schema versions and field order match the C#
//! events exactly, so either implementation reads what the other wrote (ADR 0001).

use kernel::codec::{decode_payload, encode_payload};
use kernel::{CodecError, EventCodec, EventPayload, Timestamp};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Every event the Inventory aggregate records, one variant per storage name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InventoryEvent {
    InventoryCreated(InventoryCreated),
    InventoryAdjusted(InventoryAdjusted),
    InventoryReserved(InventoryReserved),
    InventoryReleased(InventoryReleased),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct InventoryCreated {
    pub inventory_id: Uuid,
    /// The SKU exactly as it was given. Surrounding spaces are part of it.
    pub sku: String,
    pub created_utc: Timestamp,
}

impl EventPayload for InventoryCreated {
    const EVENT_TYPE: &'static str = "InventoryCreated";
    const VERSION: u16 = 1;
}

/// Stock counted in or out: a positive delta receives stock, a negative one removes it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct InventoryAdjusted {
    pub inventory_id: Uuid,
    pub sku: String,
    pub quantity_delta: i32,
    pub reason: String,
    pub adjusted_utc: Timestamp,
}

impl EventPayload for InventoryAdjusted {
    const EVENT_TYPE: &'static str = "InventoryAdjusted";
    const VERSION: u16 = 1;
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct InventoryReserved {
    pub inventory_id: Uuid,
    pub order_id: Uuid,
    pub line_id: Uuid,
    pub sku: String,
    pub quantity: i32,
    pub reserved_utc: Timestamp,
}

impl EventPayload for InventoryReserved {
    const EVENT_TYPE: &'static str = "InventoryReserved";
    const VERSION: u16 = 1;
}

/// A line's reservation handed back to the available stock. The release command names only the
/// line, so the order comes from the reservation being released.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct InventoryReleased {
    pub inventory_id: Uuid,
    pub order_id: Uuid,
    pub line_id: Uuid,
    pub reason: String,
    pub released_utc: Timestamp,
}

impl EventPayload for InventoryReleased {
    const EVENT_TYPE: &'static str = "InventoryReleased";
    const VERSION: u16 = 1;
}

impl EventCodec for InventoryEvent {
    const EVENT_TYPES: &'static [&'static str] = &[
        InventoryCreated::EVENT_TYPE,
        InventoryAdjusted::EVENT_TYPE,
        InventoryReserved::EVENT_TYPE,
        InventoryReleased::EVENT_TYPE,
    ];

    fn event_type(&self) -> &'static str {
        match self {
            Self::InventoryCreated(_) => InventoryCreated::EVENT_TYPE,
            Self::InventoryAdjusted(_) => InventoryAdjusted::EVENT_TYPE,
            Self::InventoryReserved(_) => InventoryReserved::EVENT_TYPE,
            Self::InventoryReleased(_) => InventoryReleased::EVENT_TYPE,
        }
    }

    fn event_version(&self) -> u16 {
        match self {
            Self::InventoryCreated(_) => InventoryCreated::VERSION,
            Self::InventoryAdjusted(_) => InventoryAdjusted::VERSION,
            Self::InventoryReserved(_) => InventoryReserved::VERSION,
            Self::InventoryReleased(_) => InventoryReleased::VERSION,
        }
    }

    fn encode(&self) -> Result<String, CodecError> {
        match self {
            Self::InventoryCreated(event) => encode_payload(event),
            Self::InventoryAdjusted(event) => encode_payload(event),
            Self::InventoryReserved(event) => encode_payload(event),
            Self::InventoryReleased(event) => encode_payload(event),
        }
    }

    fn decode(event_type: &str, version: u16, payload: &str) -> Result<Self, CodecError> {
        let event = match (event_type, version) {
            (InventoryCreated::EVENT_TYPE, InventoryCreated::VERSION) => {
                Self::InventoryCreated(decode_payload(event_type, version, payload)?)
            }
            (InventoryAdjusted::EVENT_TYPE, InventoryAdjusted::VERSION) => {
                Self::InventoryAdjusted(decode_payload(event_type, version, payload)?)
            }
            (InventoryReserved::EVENT_TYPE, InventoryReserved::VERSION) => {
                Self::InventoryReserved(decode_payload(event_type, version, payload)?)
            }
            (InventoryReleased::EVENT_TYPE, InventoryReleased::VERSION) => {
                Self::InventoryReleased(decode_payload(event_type, version, payload)?)
            }
            _ => return Err(crate::unknown_event::<Self>(event_type, version)),
        };
        Ok(event)
    }

    fn current_version(event_type: &str) -> Option<u16> {
        match event_type {
            InventoryCreated::EVENT_TYPE => Some(InventoryCreated::VERSION),
            InventoryAdjusted::EVENT_TYPE => Some(InventoryAdjusted::VERSION),
            InventoryReserved::EVENT_TYPE => Some(InventoryReserved::VERSION),
            InventoryReleased::EVENT_TYPE => Some(InventoryReleased::VERSION),
            _ => None,
        }
    }
}
