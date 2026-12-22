//! The facts a shipment records. Storage names, schema versions and field order match the C#
//! events exactly, so either implementation reads what the other wrote (ADR 0001).

use kernel::codec::{decode_payload, encode_payload, hyphenated};
use kernel::{CodecError, EventCodec, EventPayload, Timestamp};
use serde::{Deserialize, Serialize};
use shared_kernel::Address;
use uuid::Uuid;

/// Every event the Shipment aggregate records, one variant per storage name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ShipmentEvent {
    ShipmentScheduled(ShipmentScheduled),
    ShipmentDispatched(ShipmentDispatched),
    ShipmentDelivered(ShipmentDelivered),
    ShipmentReturned(ShipmentReturned),
}

/// One reserved order line, as a shipment carries it. The schedule command and the event share
/// this shape, so it ignores unknown fields the way every stored payload does; the command
/// refuses unknown fields at its own top level. Its Guids read as a command's do.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShipmentLine {
    #[serde(deserialize_with = "hyphenated")]
    pub order_id: Uuid,
    #[serde(deserialize_with = "hyphenated")]
    pub line_id: Uuid,
    pub sku: String,
    pub quantity: i32,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShipmentScheduled {
    pub shipment_id: Uuid,
    pub order_id: Uuid,
    pub destination: Address,
    pub lines: Vec<ShipmentLine>,
    pub scheduled_utc: Timestamp,
}

impl EventPayload for ShipmentScheduled {
    const EVENT_TYPE: &'static str = "ShipmentScheduled";
    const VERSION: u16 = 1;
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShipmentDispatched {
    pub shipment_id: Uuid,
    pub carrier_reference: String,
    pub dispatched_utc: Timestamp,
}

impl EventPayload for ShipmentDispatched {
    const EVENT_TYPE: &'static str = "ShipmentDispatched";
    const VERSION: u16 = 1;
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShipmentDelivered {
    pub shipment_id: Uuid,
    pub delivered_utc: Timestamp,
}

impl EventPayload for ShipmentDelivered {
    const EVENT_TYPE: &'static str = "ShipmentDelivered";
    const VERSION: u16 = 1;
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShipmentReturned {
    pub shipment_id: Uuid,
    pub reason: String,
    pub returned_utc: Timestamp,
}

impl EventPayload for ShipmentReturned {
    const EVENT_TYPE: &'static str = "ShipmentReturned";
    const VERSION: u16 = 1;
}

impl EventCodec for ShipmentEvent {
    const EVENT_TYPES: &'static [&'static str] = &[
        ShipmentScheduled::EVENT_TYPE,
        ShipmentDispatched::EVENT_TYPE,
        ShipmentDelivered::EVENT_TYPE,
        ShipmentReturned::EVENT_TYPE,
    ];

    fn event_type(&self) -> &'static str {
        match self {
            Self::ShipmentScheduled(_) => ShipmentScheduled::EVENT_TYPE,
            Self::ShipmentDispatched(_) => ShipmentDispatched::EVENT_TYPE,
            Self::ShipmentDelivered(_) => ShipmentDelivered::EVENT_TYPE,
            Self::ShipmentReturned(_) => ShipmentReturned::EVENT_TYPE,
        }
    }

    fn event_version(&self) -> u16 {
        match self {
            Self::ShipmentScheduled(_) => ShipmentScheduled::VERSION,
            Self::ShipmentDispatched(_) => ShipmentDispatched::VERSION,
            Self::ShipmentDelivered(_) => ShipmentDelivered::VERSION,
            Self::ShipmentReturned(_) => ShipmentReturned::VERSION,
        }
    }

    fn encode(&self) -> Result<String, CodecError> {
        match self {
            Self::ShipmentScheduled(event) => encode_payload(event),
            Self::ShipmentDispatched(event) => encode_payload(event),
            Self::ShipmentDelivered(event) => encode_payload(event),
            Self::ShipmentReturned(event) => encode_payload(event),
        }
    }

    fn decode(event_type: &str, version: u16, payload: &str) -> Result<Self, CodecError> {
        let event = match (event_type, version) {
            (ShipmentScheduled::EVENT_TYPE, ShipmentScheduled::VERSION) => {
                Self::ShipmentScheduled(decode_payload(event_type, version, payload)?)
            }
            (ShipmentDispatched::EVENT_TYPE, ShipmentDispatched::VERSION) => {
                Self::ShipmentDispatched(decode_payload(event_type, version, payload)?)
            }
            (ShipmentDelivered::EVENT_TYPE, ShipmentDelivered::VERSION) => {
                Self::ShipmentDelivered(decode_payload(event_type, version, payload)?)
            }
            (ShipmentReturned::EVENT_TYPE, ShipmentReturned::VERSION) => {
                Self::ShipmentReturned(decode_payload(event_type, version, payload)?)
            }
            _ => return Err(crate::unknown_event::<Self>(event_type, version)),
        };
        Ok(event)
    }

    fn current_version(event_type: &str) -> Option<u16> {
        match event_type {
            ShipmentScheduled::EVENT_TYPE => Some(ShipmentScheduled::VERSION),
            ShipmentDispatched::EVENT_TYPE => Some(ShipmentDispatched::VERSION),
            ShipmentDelivered::EVENT_TYPE => Some(ShipmentDelivered::VERSION),
            ShipmentReturned::EVENT_TYPE => Some(ShipmentReturned::VERSION),
            _ => None,
        }
    }
}
