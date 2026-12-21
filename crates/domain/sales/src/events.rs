//! The facts an order records. Storage names, schema versions and field order match the C#
//! events exactly, so either implementation reads what the other wrote (ADR 0001).

use kernel::codec::{decode_payload, encode_payload};
use kernel::{CodecError, EventCodec, EventPayload, Timestamp};
use serde::{Deserialize, Serialize};
use shared_kernel::{Address, Money};
use uuid::Uuid;

/// Every event the Order aggregate records, one variant per storage name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OrderEvent {
    OrderDrafted(OrderDrafted),
    OrderLineAdded(OrderLineAdded),
    OrderLineRemoved(OrderLineRemoved),
    ShippingAddressSet(ShippingAddressSet),
    OrderPlaced(OrderPlaced),
    OrderCancelled(OrderCancelled),
    OrderShipped(OrderShipped),
    OrderCompleted(OrderCompleted),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderDrafted {
    pub order_id: Uuid,
    pub customer_id: Uuid,
    pub drafted_utc: Timestamp,
    /// The service the draft entered through, such as `Api`.
    pub channel: String,
}

impl OrderDrafted {
    /// The channel a version-1 draft reads as when it was stored without one.
    pub const UNKNOWN_CHANNEL: &'static str = "unknown";
}

impl EventPayload for OrderDrafted {
    const EVENT_TYPE: &'static str = "OrderDrafted";
    const VERSION: u16 = 2;
}

/// The version-1 shape of `OrderDrafted`, from before drafts carried a channel. It is only ever
/// read, never written, and only to be lifted to the current shape. Pattern from Chapter 11.
#[derive(Deserialize)]
struct OrderDraftedV1 {
    order_id: Uuid,
    customer_id: Uuid,
    drafted_utc: Timestamp,
    // Early migration writers stamped some drafts that do carry a channel as version 1. Keep the
    // value they wrote; fall back to "unknown" only when it is absent or null.
    #[serde(default)]
    channel: Option<String>,
}

impl From<OrderDraftedV1> for OrderDrafted {
    fn from(v1: OrderDraftedV1) -> Self {
        Self {
            order_id: v1.order_id,
            customer_id: v1.customer_id,
            drafted_utc: v1.drafted_utc,
            channel: v1
                .channel
                .unwrap_or_else(|| Self::UNKNOWN_CHANNEL.to_owned()),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderLineAdded {
    pub order_id: Uuid,
    pub line_id: Uuid,
    pub sku: String,
    pub quantity: i32,
    pub unit_price: Money,
    pub added_utc: Timestamp,
}

impl EventPayload for OrderLineAdded {
    const EVENT_TYPE: &'static str = "OrderLineAdded";
    const VERSION: u16 = 1;
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderLineRemoved {
    pub order_id: Uuid,
    pub line_id: Uuid,
    pub removed_utc: Timestamp,
}

impl EventPayload for OrderLineRemoved {
    const EVENT_TYPE: &'static str = "OrderLineRemoved";
    const VERSION: u16 = 1;
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShippingAddressSet {
    pub order_id: Uuid,
    pub shipping_address: Address,
    pub set_utc: Timestamp,
}

impl EventPayload for ShippingAddressSet {
    const EVENT_TYPE: &'static str = "ShippingAddressSet";
    const VERSION: u16 = 1;
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderPlaced {
    pub order_id: Uuid,
    pub customer_id: Uuid,
    pub total: Money,
    pub placed_utc: Timestamp,
}

impl EventPayload for OrderPlaced {
    const EVENT_TYPE: &'static str = "OrderPlaced";
    const VERSION: u16 = 1;
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderCancelled {
    pub order_id: Uuid,
    pub reason: String,
    pub issued_by_user_id: Uuid,
    pub cancelled_utc: Timestamp,
}

impl EventPayload for OrderCancelled {
    const EVENT_TYPE: &'static str = "OrderCancelled";
    const VERSION: u16 = 1;
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderShipped {
    pub order_id: Uuid,
    pub carrier: String,
    pub tracking_number: String,
    pub shipped_utc: Timestamp,
}

impl EventPayload for OrderShipped {
    const EVENT_TYPE: &'static str = "OrderShipped";
    const VERSION: u16 = 1;
}

/// The order's own lifecycle terminal, recorded when fulfillment reports the shipment delivered.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderCompleted {
    pub order_id: Uuid,
    pub completed_utc: Timestamp,
}

impl EventPayload for OrderCompleted {
    const EVENT_TYPE: &'static str = "OrderCompleted";
    const VERSION: u16 = 1;
}

impl EventCodec for OrderEvent {
    const EVENT_TYPES: &'static [&'static str] = &[
        OrderDrafted::EVENT_TYPE,
        OrderLineAdded::EVENT_TYPE,
        OrderLineRemoved::EVENT_TYPE,
        ShippingAddressSet::EVENT_TYPE,
        OrderPlaced::EVENT_TYPE,
        OrderCancelled::EVENT_TYPE,
        OrderShipped::EVENT_TYPE,
        OrderCompleted::EVENT_TYPE,
    ];

    fn event_type(&self) -> &'static str {
        match self {
            Self::OrderDrafted(_) => OrderDrafted::EVENT_TYPE,
            Self::OrderLineAdded(_) => OrderLineAdded::EVENT_TYPE,
            Self::OrderLineRemoved(_) => OrderLineRemoved::EVENT_TYPE,
            Self::ShippingAddressSet(_) => ShippingAddressSet::EVENT_TYPE,
            Self::OrderPlaced(_) => OrderPlaced::EVENT_TYPE,
            Self::OrderCancelled(_) => OrderCancelled::EVENT_TYPE,
            Self::OrderShipped(_) => OrderShipped::EVENT_TYPE,
            Self::OrderCompleted(_) => OrderCompleted::EVENT_TYPE,
        }
    }

    fn event_version(&self) -> u16 {
        match self {
            Self::OrderDrafted(_) => OrderDrafted::VERSION,
            Self::OrderLineAdded(_) => OrderLineAdded::VERSION,
            Self::OrderLineRemoved(_) => OrderLineRemoved::VERSION,
            Self::ShippingAddressSet(_) => ShippingAddressSet::VERSION,
            Self::OrderPlaced(_) => OrderPlaced::VERSION,
            Self::OrderCancelled(_) => OrderCancelled::VERSION,
            Self::OrderShipped(_) => OrderShipped::VERSION,
            Self::OrderCompleted(_) => OrderCompleted::VERSION,
        }
    }

    fn encode(&self) -> Result<String, CodecError> {
        match self {
            Self::OrderDrafted(event) => encode_payload(event),
            Self::OrderLineAdded(event) => encode_payload(event),
            Self::OrderLineRemoved(event) => encode_payload(event),
            Self::ShippingAddressSet(event) => encode_payload(event),
            Self::OrderPlaced(event) => encode_payload(event),
            Self::OrderCancelled(event) => encode_payload(event),
            Self::OrderShipped(event) => encode_payload(event),
            Self::OrderCompleted(event) => encode_payload(event),
        }
    }

    fn decode(event_type: &str, version: u16, payload: &str) -> Result<Self, CodecError> {
        let event = match (event_type, version) {
            (OrderDrafted::EVENT_TYPE, 1) => Self::OrderDrafted(
                decode_payload::<OrderDraftedV1>(event_type, version, payload)?.into(),
            ),
            (OrderDrafted::EVENT_TYPE, OrderDrafted::VERSION) => {
                Self::OrderDrafted(decode_payload(event_type, version, payload)?)
            }
            (OrderLineAdded::EVENT_TYPE, OrderLineAdded::VERSION) => {
                Self::OrderLineAdded(decode_payload(event_type, version, payload)?)
            }
            (OrderLineRemoved::EVENT_TYPE, OrderLineRemoved::VERSION) => {
                Self::OrderLineRemoved(decode_payload(event_type, version, payload)?)
            }
            (ShippingAddressSet::EVENT_TYPE, ShippingAddressSet::VERSION) => {
                Self::ShippingAddressSet(decode_payload(event_type, version, payload)?)
            }
            (OrderPlaced::EVENT_TYPE, OrderPlaced::VERSION) => {
                Self::OrderPlaced(decode_payload(event_type, version, payload)?)
            }
            (OrderCancelled::EVENT_TYPE, OrderCancelled::VERSION) => {
                Self::OrderCancelled(decode_payload(event_type, version, payload)?)
            }
            (OrderShipped::EVENT_TYPE, OrderShipped::VERSION) => {
                Self::OrderShipped(decode_payload(event_type, version, payload)?)
            }
            (OrderCompleted::EVENT_TYPE, OrderCompleted::VERSION) => {
                Self::OrderCompleted(decode_payload(event_type, version, payload)?)
            }
            _ => return Err(unknown(event_type, version)),
        };
        Ok(event)
    }

    fn current_version(event_type: &str) -> Option<u16> {
        match event_type {
            OrderDrafted::EVENT_TYPE => Some(OrderDrafted::VERSION),
            OrderLineAdded::EVENT_TYPE => Some(OrderLineAdded::VERSION),
            OrderLineRemoved::EVENT_TYPE => Some(OrderLineRemoved::VERSION),
            ShippingAddressSet::EVENT_TYPE => Some(ShippingAddressSet::VERSION),
            OrderPlaced::EVENT_TYPE => Some(OrderPlaced::VERSION),
            OrderCancelled::EVENT_TYPE => Some(OrderCancelled::VERSION),
            OrderShipped::EVENT_TYPE => Some(OrderShipped::VERSION),
            OrderCompleted::EVENT_TYPE => Some(OrderCompleted::VERSION),
            _ => None,
        }
    }
}

fn unknown(event_type: &str, version: u16) -> CodecError {
    match OrderEvent::current_version(event_type) {
        Some(_) => CodecError::UnknownSchemaVersion {
            event_type: event_type.to_owned(),
            version,
        },
        None => CodecError::UnknownEventType {
            event_type: event_type.to_owned(),
        },
    }
}
