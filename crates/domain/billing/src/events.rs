//! The facts a payment records. Storage names, schema versions and field order match the C#
//! events exactly, so either implementation reads what the other wrote (ADR 0001).

use kernel::codec::{decode_payload, encode_payload};
use kernel::{CodecError, EventCodec, EventPayload, Timestamp};
use serde::{Deserialize, Serialize};
use shared_kernel::Money;
use uuid::Uuid;

/// Every event the Payment aggregate records, one variant per storage name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PaymentEvent {
    PaymentAuthorized(PaymentAuthorized),
    PaymentCaptured(PaymentCaptured),
    PaymentRefunded(PaymentRefunded),
    PaymentVoided(PaymentVoided),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PaymentAuthorized {
    pub payment_id: Uuid,
    /// A plain id: Billing imports no Sales type.
    pub order_id: Uuid,
    pub amount: Money,
    pub payment_method_reference: String,
    pub authorized_utc: Timestamp,
}

impl EventPayload for PaymentAuthorized {
    const EVENT_TYPE: &'static str = "PaymentAuthorized";
    const VERSION: u16 = 1;
}

/// The money moved. `amount` is what the capture took, which today is always the whole
/// authorization: partial captures are deferred.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PaymentCaptured {
    pub payment_id: Uuid,
    pub amount: Money,
    pub captured_utc: Timestamp,
}

impl EventPayload for PaymentCaptured {
    const EVENT_TYPE: &'static str = "PaymentCaptured";
    const VERSION: u16 = 1;
}

/// The captured money returned. `amount` is what the capture took, returned in full: partial
/// refunds are deferred.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PaymentRefunded {
    pub payment_id: Uuid,
    pub amount: Money,
    pub reason: String,
    pub refunded_utc: Timestamp,
}

impl EventPayload for PaymentRefunded {
    const EVENT_TYPE: &'static str = "PaymentRefunded";
    const VERSION: u16 = 1;
}

/// The authorization released before any money moved.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PaymentVoided {
    pub payment_id: Uuid,
    pub reason: String,
    pub voided_utc: Timestamp,
}

impl EventPayload for PaymentVoided {
    const EVENT_TYPE: &'static str = "PaymentVoided";
    const VERSION: u16 = 1;
}

impl EventCodec for PaymentEvent {
    const EVENT_TYPES: &'static [&'static str] = &[
        PaymentAuthorized::EVENT_TYPE,
        PaymentCaptured::EVENT_TYPE,
        PaymentRefunded::EVENT_TYPE,
        PaymentVoided::EVENT_TYPE,
    ];

    fn event_type(&self) -> &'static str {
        match self {
            Self::PaymentAuthorized(_) => PaymentAuthorized::EVENT_TYPE,
            Self::PaymentCaptured(_) => PaymentCaptured::EVENT_TYPE,
            Self::PaymentRefunded(_) => PaymentRefunded::EVENT_TYPE,
            Self::PaymentVoided(_) => PaymentVoided::EVENT_TYPE,
        }
    }

    fn event_version(&self) -> u16 {
        match self {
            Self::PaymentAuthorized(_) => PaymentAuthorized::VERSION,
            Self::PaymentCaptured(_) => PaymentCaptured::VERSION,
            Self::PaymentRefunded(_) => PaymentRefunded::VERSION,
            Self::PaymentVoided(_) => PaymentVoided::VERSION,
        }
    }

    fn encode(&self) -> Result<String, CodecError> {
        match self {
            Self::PaymentAuthorized(event) => encode_payload(event),
            Self::PaymentCaptured(event) => encode_payload(event),
            Self::PaymentRefunded(event) => encode_payload(event),
            Self::PaymentVoided(event) => encode_payload(event),
        }
    }

    fn decode(event_type: &str, version: u16, payload: &str) -> Result<Self, CodecError> {
        let event = match (event_type, version) {
            (PaymentAuthorized::EVENT_TYPE, PaymentAuthorized::VERSION) => {
                Self::PaymentAuthorized(decode_payload(event_type, version, payload)?)
            }
            (PaymentCaptured::EVENT_TYPE, PaymentCaptured::VERSION) => {
                Self::PaymentCaptured(decode_payload(event_type, version, payload)?)
            }
            (PaymentRefunded::EVENT_TYPE, PaymentRefunded::VERSION) => {
                Self::PaymentRefunded(decode_payload(event_type, version, payload)?)
            }
            (PaymentVoided::EVENT_TYPE, PaymentVoided::VERSION) => {
                Self::PaymentVoided(decode_payload(event_type, version, payload)?)
            }
            _ => return Err(unknown(event_type, version)),
        };
        Ok(event)
    }

    fn current_version(event_type: &str) -> Option<u16> {
        match event_type {
            PaymentAuthorized::EVENT_TYPE => Some(PaymentAuthorized::VERSION),
            PaymentCaptured::EVENT_TYPE => Some(PaymentCaptured::VERSION),
            PaymentRefunded::EVENT_TYPE => Some(PaymentRefunded::VERSION),
            PaymentVoided::EVENT_TYPE => Some(PaymentVoided::VERSION),
            _ => None,
        }
    }
}

fn unknown(event_type: &str, version: u16) -> CodecError {
    match PaymentEvent::current_version(event_type) {
        Some(_) => CodecError::UnknownSchemaVersion {
            event_type: event_type.to_owned(),
            version,
        },
        None => CodecError::UnknownEventType {
            event_type: event_type.to_owned(),
        },
    }
}
