//! The facts the order fulfillment process manager records on its own stream. Storage names,
//! schema versions and field order match the C# events exactly, so either implementation reads
//! what the other wrote (ADR 0001).
//!
//! An event that carries nothing is a braced empty struct, because C# writes `{}` for it and a
//! unit struct would encode as `null`.

use std::fmt;

use kernel::codec::{decode_payload, encode_payload};
use kernel::{CodecError, EventCodec, EventPayload};
use serde::de::{self, Unexpected, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use shared_kernel::Money;
use uuid::Uuid;

/// Every event the order fulfillment process manager records, one variant per storage name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OrderFulfillmentEvent {
    OrderFulfillmentStarted(OrderFulfillmentStarted),
    PaymentAuthorizationRecorded(PaymentAuthorizationRecorded),
    ReservationSucceeded(ReservationSucceeded),
    ReservationFailed(ReservationFailed),
    InventoryReservationsCompleted(InventoryReservationsCompleted),
    ShipmentSchedulingRequested(ShipmentSchedulingRequested),
    ShipmentDispatchRecorded(ShipmentDispatchRecorded),
    ShipmentDeliveryRecorded(ShipmentDeliveryRecorded),
    OrderFulfillmentCancellationStarted(OrderFulfillmentCancellationStarted),
    ReservationReleased(ReservationReleased),
    PaymentVoidRequested(PaymentVoidRequested),
    OrderFulfillmentCompleted(OrderFulfillmentCompleted),
}

/// A placed order taken on, with the payment id minted for it before anything was sent.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderFulfillmentStarted {
    pub order_id: Uuid,
    /// The placed total, which the authorization must match.
    pub order_total: Money,
    pub payment_id: Uuid,
}

impl EventPayload for OrderFulfillmentStarted {
    const EVENT_TYPE: &'static str = "OrderFulfillmentStarted";
    const VERSION: u16 = 1;
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PaymentAuthorizationRecorded {}

impl EventPayload for PaymentAuthorizationRecorded {
    const EVENT_TYPE: &'static str = "PaymentAuthorizationRecorded";
    const VERSION: u16 = 1;
}

/// One order line's stock held, and by which inventory, so a compensation knows where to release.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReservationSucceeded {
    pub line_id: Uuid,
    pub sku: String,
    pub quantity: i32,
    pub inventory_id: Uuid,
}

impl EventPayload for ReservationSucceeded {
    const EVENT_TYPE: &'static str = "ReservationSucceeded";
    const VERSION: u16 = 1;
}

/// One order line that could not be reserved, in the words of whoever refused it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReservationFailed {
    pub line_id: Uuid,
    pub sku: String,
    pub quantity: i32,
    pub reason: String,
}

impl EventPayload for ReservationFailed {
    const EVENT_TYPE: &'static str = "ReservationFailed";
    const VERSION: u16 = 1;
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct InventoryReservationsCompleted {}

impl EventPayload for InventoryReservationsCompleted {
    const EVENT_TYPE: &'static str = "InventoryReservationsCompleted";
    const VERSION: u16 = 1;
}

/// The shipment id minted for the order, saved before the command that carries it is sent.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShipmentSchedulingRequested {
    pub shipment_id: Uuid,
}

impl EventPayload for ShipmentSchedulingRequested {
    const EVENT_TYPE: &'static str = "ShipmentSchedulingRequested";
    const VERSION: u16 = 1;
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShipmentDispatchRecorded {}

impl EventPayload for ShipmentDispatchRecorded {
    const EVENT_TYPE: &'static str = "ShipmentDispatchRecorded";
    const VERSION: u16 = 1;
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShipmentDeliveryRecorded {}

impl EventPayload for ShipmentDeliveryRecorded {
    const EVENT_TYPE: &'static str = "ShipmentDeliveryRecorded";
    const VERSION: u16 = 1;
}

/// The reason the workflow gave up. Every compensating command after it carries this reason, so a
/// redelivery resumes the cancellation in the same words.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderFulfillmentCancellationStarted {
    pub reason: String,
}

impl EventPayload for OrderFulfillmentCancellationStarted {
    const EVENT_TYPE: &'static str = "OrderFulfillmentCancellationStarted";
    const VERSION: u16 = 1;
}

/// One reserved line given back during compensation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReservationReleased {
    pub line_id: Uuid,
}

impl EventPayload for ReservationReleased {
    const EVENT_TYPE: &'static str = "ReservationReleased";
    const VERSION: u16 = 1;
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PaymentVoidRequested {
    pub reason: String,
}

impl EventPayload for PaymentVoidRequested {
    const EVENT_TYPE: &'static str = "PaymentVoidRequested";
    const VERSION: u16 = 1;
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderFulfillmentCompleted {
    pub outcome: OrderFulfillmentOutcome,
}

impl EventPayload for OrderFulfillmentCompleted {
    const EVENT_TYPE: &'static str = "OrderFulfillmentCompleted";
    const VERSION: u16 = 1;
}

/// How the workflow finished. C# stores the enum's number, so the wire form is `0` or `1`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OrderFulfillmentOutcome {
    Completed = 0,
    Cancelled = 1,
}

impl OrderFulfillmentOutcome {
    fn from_number(number: u64) -> Option<Self> {
        match number {
            0 => Some(Self::Completed),
            1 => Some(Self::Cancelled),
            _ => None,
        }
    }
}

impl Serialize for OrderFulfillmentOutcome {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_u8(*self as u8)
    }
}

// A number that names no outcome fails to decode, so a finished workflow never replays into a
// state the reactions do not know.
impl<'de> Deserialize<'de> for OrderFulfillmentOutcome {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_u64(OutcomeNumber)
    }
}

/// Reads a stored outcome number. Any integer that names no outcome gets the same refusal,
/// whatever width it arrived in, and a name or a fraction is refused as the wrong type.
struct OutcomeNumber;

impl Visitor<'_> for OutcomeNumber {
    type Value = OrderFulfillmentOutcome;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("an outcome number: 0 Completed or 1 Cancelled")
    }

    fn visit_u64<E: de::Error>(self, number: u64) -> Result<OrderFulfillmentOutcome, E> {
        OrderFulfillmentOutcome::from_number(number)
            .ok_or_else(|| E::invalid_value(Unexpected::Unsigned(number), &self))
    }

    fn visit_i64<E: de::Error>(self, number: i64) -> Result<OrderFulfillmentOutcome, E> {
        u64::try_from(number)
            .ok()
            .and_then(OrderFulfillmentOutcome::from_number)
            .ok_or_else(|| E::invalid_value(Unexpected::Signed(number), &self))
    }
}

impl EventCodec for OrderFulfillmentEvent {
    const EVENT_TYPES: &'static [&'static str] = &[
        OrderFulfillmentStarted::EVENT_TYPE,
        PaymentAuthorizationRecorded::EVENT_TYPE,
        ReservationSucceeded::EVENT_TYPE,
        ReservationFailed::EVENT_TYPE,
        InventoryReservationsCompleted::EVENT_TYPE,
        ShipmentSchedulingRequested::EVENT_TYPE,
        ShipmentDispatchRecorded::EVENT_TYPE,
        ShipmentDeliveryRecorded::EVENT_TYPE,
        OrderFulfillmentCancellationStarted::EVENT_TYPE,
        ReservationReleased::EVENT_TYPE,
        PaymentVoidRequested::EVENT_TYPE,
        OrderFulfillmentCompleted::EVENT_TYPE,
    ];

    fn event_type(&self) -> &'static str {
        match self {
            Self::OrderFulfillmentStarted(_) => OrderFulfillmentStarted::EVENT_TYPE,
            Self::PaymentAuthorizationRecorded(_) => PaymentAuthorizationRecorded::EVENT_TYPE,
            Self::ReservationSucceeded(_) => ReservationSucceeded::EVENT_TYPE,
            Self::ReservationFailed(_) => ReservationFailed::EVENT_TYPE,
            Self::InventoryReservationsCompleted(_) => InventoryReservationsCompleted::EVENT_TYPE,
            Self::ShipmentSchedulingRequested(_) => ShipmentSchedulingRequested::EVENT_TYPE,
            Self::ShipmentDispatchRecorded(_) => ShipmentDispatchRecorded::EVENT_TYPE,
            Self::ShipmentDeliveryRecorded(_) => ShipmentDeliveryRecorded::EVENT_TYPE,
            Self::OrderFulfillmentCancellationStarted(_) => {
                OrderFulfillmentCancellationStarted::EVENT_TYPE
            }
            Self::ReservationReleased(_) => ReservationReleased::EVENT_TYPE,
            Self::PaymentVoidRequested(_) => PaymentVoidRequested::EVENT_TYPE,
            Self::OrderFulfillmentCompleted(_) => OrderFulfillmentCompleted::EVENT_TYPE,
        }
    }

    fn event_version(&self) -> u16 {
        match self {
            Self::OrderFulfillmentStarted(_) => OrderFulfillmentStarted::VERSION,
            Self::PaymentAuthorizationRecorded(_) => PaymentAuthorizationRecorded::VERSION,
            Self::ReservationSucceeded(_) => ReservationSucceeded::VERSION,
            Self::ReservationFailed(_) => ReservationFailed::VERSION,
            Self::InventoryReservationsCompleted(_) => InventoryReservationsCompleted::VERSION,
            Self::ShipmentSchedulingRequested(_) => ShipmentSchedulingRequested::VERSION,
            Self::ShipmentDispatchRecorded(_) => ShipmentDispatchRecorded::VERSION,
            Self::ShipmentDeliveryRecorded(_) => ShipmentDeliveryRecorded::VERSION,
            Self::OrderFulfillmentCancellationStarted(_) => {
                OrderFulfillmentCancellationStarted::VERSION
            }
            Self::ReservationReleased(_) => ReservationReleased::VERSION,
            Self::PaymentVoidRequested(_) => PaymentVoidRequested::VERSION,
            Self::OrderFulfillmentCompleted(_) => OrderFulfillmentCompleted::VERSION,
        }
    }

    fn encode(&self) -> Result<String, CodecError> {
        match self {
            Self::OrderFulfillmentStarted(event) => encode_payload(event),
            Self::PaymentAuthorizationRecorded(event) => encode_payload(event),
            Self::ReservationSucceeded(event) => encode_payload(event),
            Self::ReservationFailed(event) => encode_payload(event),
            Self::InventoryReservationsCompleted(event) => encode_payload(event),
            Self::ShipmentSchedulingRequested(event) => encode_payload(event),
            Self::ShipmentDispatchRecorded(event) => encode_payload(event),
            Self::ShipmentDeliveryRecorded(event) => encode_payload(event),
            Self::OrderFulfillmentCancellationStarted(event) => encode_payload(event),
            Self::ReservationReleased(event) => encode_payload(event),
            Self::PaymentVoidRequested(event) => encode_payload(event),
            Self::OrderFulfillmentCompleted(event) => encode_payload(event),
        }
    }

    fn decode(event_type: &str, version: u16, payload: &str) -> Result<Self, CodecError> {
        let event = match (event_type, version) {
            (OrderFulfillmentStarted::EVENT_TYPE, OrderFulfillmentStarted::VERSION) => {
                Self::OrderFulfillmentStarted(decode_payload(event_type, version, payload)?)
            }
            (PaymentAuthorizationRecorded::EVENT_TYPE, PaymentAuthorizationRecorded::VERSION) => {
                Self::PaymentAuthorizationRecorded(decode_payload(event_type, version, payload)?)
            }
            (ReservationSucceeded::EVENT_TYPE, ReservationSucceeded::VERSION) => {
                Self::ReservationSucceeded(decode_payload(event_type, version, payload)?)
            }
            (ReservationFailed::EVENT_TYPE, ReservationFailed::VERSION) => {
                Self::ReservationFailed(decode_payload(event_type, version, payload)?)
            }
            (
                InventoryReservationsCompleted::EVENT_TYPE,
                InventoryReservationsCompleted::VERSION,
            ) => {
                Self::InventoryReservationsCompleted(decode_payload(event_type, version, payload)?)
            }
            (ShipmentSchedulingRequested::EVENT_TYPE, ShipmentSchedulingRequested::VERSION) => {
                Self::ShipmentSchedulingRequested(decode_payload(event_type, version, payload)?)
            }
            (ShipmentDispatchRecorded::EVENT_TYPE, ShipmentDispatchRecorded::VERSION) => {
                Self::ShipmentDispatchRecorded(decode_payload(event_type, version, payload)?)
            }
            (ShipmentDeliveryRecorded::EVENT_TYPE, ShipmentDeliveryRecorded::VERSION) => {
                Self::ShipmentDeliveryRecorded(decode_payload(event_type, version, payload)?)
            }
            (
                OrderFulfillmentCancellationStarted::EVENT_TYPE,
                OrderFulfillmentCancellationStarted::VERSION,
            ) => Self::OrderFulfillmentCancellationStarted(decode_payload(
                event_type, version, payload,
            )?),
            (ReservationReleased::EVENT_TYPE, ReservationReleased::VERSION) => {
                Self::ReservationReleased(decode_payload(event_type, version, payload)?)
            }
            (PaymentVoidRequested::EVENT_TYPE, PaymentVoidRequested::VERSION) => {
                Self::PaymentVoidRequested(decode_payload(event_type, version, payload)?)
            }
            (OrderFulfillmentCompleted::EVENT_TYPE, OrderFulfillmentCompleted::VERSION) => {
                Self::OrderFulfillmentCompleted(decode_payload(event_type, version, payload)?)
            }
            _ => return Err(unknown(event_type, version)),
        };
        Ok(event)
    }

    fn current_version(event_type: &str) -> Option<u16> {
        match event_type {
            OrderFulfillmentStarted::EVENT_TYPE => Some(OrderFulfillmentStarted::VERSION),
            PaymentAuthorizationRecorded::EVENT_TYPE => Some(PaymentAuthorizationRecorded::VERSION),
            ReservationSucceeded::EVENT_TYPE => Some(ReservationSucceeded::VERSION),
            ReservationFailed::EVENT_TYPE => Some(ReservationFailed::VERSION),
            InventoryReservationsCompleted::EVENT_TYPE => {
                Some(InventoryReservationsCompleted::VERSION)
            }
            ShipmentSchedulingRequested::EVENT_TYPE => Some(ShipmentSchedulingRequested::VERSION),
            ShipmentDispatchRecorded::EVENT_TYPE => Some(ShipmentDispatchRecorded::VERSION),
            ShipmentDeliveryRecorded::EVENT_TYPE => Some(ShipmentDeliveryRecorded::VERSION),
            OrderFulfillmentCancellationStarted::EVENT_TYPE => {
                Some(OrderFulfillmentCancellationStarted::VERSION)
            }
            ReservationReleased::EVENT_TYPE => Some(ReservationReleased::VERSION),
            PaymentVoidRequested::EVENT_TYPE => Some(PaymentVoidRequested::VERSION),
            OrderFulfillmentCompleted::EVENT_TYPE => Some(OrderFulfillmentCompleted::VERSION),
            _ => None,
        }
    }
}

fn unknown(event_type: &str, version: u16) -> CodecError {
    match OrderFulfillmentEvent::current_version(event_type) {
        Some(_) => CodecError::UnknownSchemaVersion {
            event_type: event_type.to_owned(),
            version,
        },
        None => CodecError::UnknownEventType {
            event_type: event_type.to_owned(),
        },
    }
}
