//! The facts the return workflow records on its own stream. Storage names, schema versions and
//! field order match the C# events exactly, so either implementation reads what the other wrote
//! (ADR 0001).

use kernel::codec::{decode_payload, encode_payload};
use kernel::{CodecError, EventCodec, EventPayload};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Every event the return workflow records, one variant per storage name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReturnEvent {
    ReturnProcessingStarted(ReturnProcessingStarted),
    InventoryRestockRecorded(InventoryRestockRecorded),
    PaymentVoidRecorded(PaymentVoidRecorded),
    ReturnProcessingCompleted(ReturnProcessingCompleted),
    ReturnProcessingStuck(ReturnProcessingStuck),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReturnProcessingStarted {
    pub order_id: Uuid,
}

impl EventPayload for ReturnProcessingStarted {
    const EVENT_TYPE: &'static str = "ReturnProcessingStarted";
    const VERSION: u16 = 1;
}

/// Every returned line went back on the shelf. The restock keeps no per-line outcome, so a
/// retried return sends every line again and the command pipeline answers the repeats.
// Braces, not a unit struct: C# stores an empty object, and serde writes a unit struct as null.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct InventoryRestockRecorded {}

impl EventPayload for InventoryRestockRecorded {
    const EVENT_TYPE: &'static str = "InventoryRestockRecorded";
    const VERSION: u16 = 1;
}

/// Billing accepted the void. It is always saved beside [`ReturnProcessingCompleted`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PaymentVoidRecorded {}

impl EventPayload for PaymentVoidRecorded {
    const EVENT_TYPE: &'static str = "PaymentVoidRecorded";
    const VERSION: u16 = 1;
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReturnProcessingCompleted {}

impl EventPayload for ReturnProcessingCompleted {
    const EVENT_TYPE: &'static str = "ReturnProcessingCompleted";
    const VERSION: u16 = 1;
}

/// A step failed and the return halts for a person to resolve. The reason says what failed and,
/// for a restock, how many lines went back on the shelf, because nothing restocked is reversed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReturnProcessingStuck {
    pub reason: String,
}

impl EventPayload for ReturnProcessingStuck {
    const EVENT_TYPE: &'static str = "ReturnProcessingStuck";
    const VERSION: u16 = 1;
}

impl EventCodec for ReturnEvent {
    const EVENT_TYPES: &'static [&'static str] = &[
        ReturnProcessingStarted::EVENT_TYPE,
        InventoryRestockRecorded::EVENT_TYPE,
        PaymentVoidRecorded::EVENT_TYPE,
        ReturnProcessingCompleted::EVENT_TYPE,
        ReturnProcessingStuck::EVENT_TYPE,
    ];

    fn event_type(&self) -> &'static str {
        match self {
            Self::ReturnProcessingStarted(_) => ReturnProcessingStarted::EVENT_TYPE,
            Self::InventoryRestockRecorded(_) => InventoryRestockRecorded::EVENT_TYPE,
            Self::PaymentVoidRecorded(_) => PaymentVoidRecorded::EVENT_TYPE,
            Self::ReturnProcessingCompleted(_) => ReturnProcessingCompleted::EVENT_TYPE,
            Self::ReturnProcessingStuck(_) => ReturnProcessingStuck::EVENT_TYPE,
        }
    }

    fn event_version(&self) -> u16 {
        match self {
            Self::ReturnProcessingStarted(_) => ReturnProcessingStarted::VERSION,
            Self::InventoryRestockRecorded(_) => InventoryRestockRecorded::VERSION,
            Self::PaymentVoidRecorded(_) => PaymentVoidRecorded::VERSION,
            Self::ReturnProcessingCompleted(_) => ReturnProcessingCompleted::VERSION,
            Self::ReturnProcessingStuck(_) => ReturnProcessingStuck::VERSION,
        }
    }

    fn encode(&self) -> Result<String, CodecError> {
        match self {
            Self::ReturnProcessingStarted(event) => encode_payload(event),
            Self::InventoryRestockRecorded(event) => encode_payload(event),
            Self::PaymentVoidRecorded(event) => encode_payload(event),
            Self::ReturnProcessingCompleted(event) => encode_payload(event),
            Self::ReturnProcessingStuck(event) => encode_payload(event),
        }
    }

    fn decode(event_type: &str, version: u16, payload: &str) -> Result<Self, CodecError> {
        let event = match (event_type, version) {
            (ReturnProcessingStarted::EVENT_TYPE, ReturnProcessingStarted::VERSION) => {
                Self::ReturnProcessingStarted(decode_payload(event_type, version, payload)?)
            }
            (InventoryRestockRecorded::EVENT_TYPE, InventoryRestockRecorded::VERSION) => {
                Self::InventoryRestockRecorded(decode_payload(event_type, version, payload)?)
            }
            (PaymentVoidRecorded::EVENT_TYPE, PaymentVoidRecorded::VERSION) => {
                Self::PaymentVoidRecorded(decode_payload(event_type, version, payload)?)
            }
            (ReturnProcessingCompleted::EVENT_TYPE, ReturnProcessingCompleted::VERSION) => {
                Self::ReturnProcessingCompleted(decode_payload(event_type, version, payload)?)
            }
            (ReturnProcessingStuck::EVENT_TYPE, ReturnProcessingStuck::VERSION) => {
                Self::ReturnProcessingStuck(decode_payload(event_type, version, payload)?)
            }
            _ => return Err(unknown(event_type, version)),
        };
        Ok(event)
    }

    fn current_version(event_type: &str) -> Option<u16> {
        match event_type {
            ReturnProcessingStarted::EVENT_TYPE => Some(ReturnProcessingStarted::VERSION),
            InventoryRestockRecorded::EVENT_TYPE => Some(InventoryRestockRecorded::VERSION),
            PaymentVoidRecorded::EVENT_TYPE => Some(PaymentVoidRecorded::VERSION),
            ReturnProcessingCompleted::EVENT_TYPE => Some(ReturnProcessingCompleted::VERSION),
            ReturnProcessingStuck::EVENT_TYPE => Some(ReturnProcessingStuck::VERSION),
            _ => None,
        }
    }
}

// An unknown version of a known event means this build is older than the history it reads; an
// unknown name means the stream is not this workflow's at all. The two get different fixes, so
// the error says which.
fn unknown(event_type: &str, version: u16) -> CodecError {
    match ReturnEvent::current_version(event_type) {
        Some(_) => CodecError::UnknownSchemaVersion {
            event_type: event_type.to_owned(),
            version,
        },
        None => CodecError::UnknownEventType {
            event_type: event_type.to_owned(),
        },
    }
}
