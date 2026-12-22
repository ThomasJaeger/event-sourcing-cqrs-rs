//! What the order fulfillment process manager answers: five events from the aggregates it
//! coordinates and the two timeouts it schedules for itself. Pattern from Chapter 10.

use billing::{PaymentAuthorized, PaymentEvent};
use fulfillment::{ShipmentDelivered, ShipmentDispatched, ShipmentEvent};
use kernel::codec::{decode_command, hyphenated};
use kernel::{CodecError, EventCodec, EventPayload};
use process_manager::{Message, Timeout};
use sales::{OrderCancelled, OrderEvent, OrderPlaced};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// One delivered event or timeout. An event arrives decoded through the codec of the aggregate
/// that recorded it, so a stored shape older than today's arrives upcast.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OrderFulfillmentMessage {
    OrderPlaced(OrderPlaced),
    OrderCancelled(OrderCancelled),
    PaymentAuthorized(PaymentAuthorized),
    ShipmentDispatched(ShipmentDispatched),
    ShipmentDelivered(ShipmentDelivered),
    TimeoutAwaitingPaymentForOrder(TimeoutAwaitingPaymentForOrder),
    TimeoutAwaitingDispatchForOrder(TimeoutAwaitingDispatchForOrder),
}

/// Scheduled when an order is taken on, due an hour after its placement: a payment that has not
/// been authorized by then cancels the order.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TimeoutAwaitingPaymentForOrder {
    #[serde(deserialize_with = "hyphenated")]
    pub order_id: Uuid,
}

impl Timeout for TimeoutAwaitingPaymentForOrder {
    const COMMAND_TYPE: &'static str = "TimeoutAwaitingPaymentForOrder";
    const TYPE_NAMESPACE: &'static str = "EventSourcingCqrs.ProcessManagers.OrderFulfillment";
}

/// Scheduled with the shipment request, due two days later: a shipment that has not left the
/// warehouse by then cancels the order and gives back everything held for it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TimeoutAwaitingDispatchForOrder {
    #[serde(deserialize_with = "hyphenated")]
    pub order_id: Uuid,
}

impl Timeout for TimeoutAwaitingDispatchForOrder {
    const COMMAND_TYPE: &'static str = "TimeoutAwaitingDispatchForOrder";
    const TYPE_NAMESPACE: &'static str = "EventSourcingCqrs.ProcessManagers.OrderFulfillment";
}

impl Message for OrderFulfillmentMessage {
    const EVENT_TYPES: &'static [&'static str] = &[
        OrderPlaced::EVENT_TYPE,
        OrderCancelled::EVENT_TYPE,
        PaymentAuthorized::EVENT_TYPE,
        ShipmentDispatched::EVENT_TYPE,
        ShipmentDelivered::EVENT_TYPE,
    ];

    const TIMEOUT_TYPES: &'static [&'static str] = &[
        TimeoutAwaitingPaymentForOrder::COMMAND_TYPE,
        TimeoutAwaitingDispatchForOrder::COMMAND_TYPE,
    ];

    fn current_version(event_type: &str) -> Option<u16> {
        match event_type {
            OrderPlaced::EVENT_TYPE | OrderCancelled::EVENT_TYPE => {
                OrderEvent::current_version(event_type)
            }
            PaymentAuthorized::EVENT_TYPE => PaymentEvent::current_version(event_type),
            ShipmentDispatched::EVENT_TYPE | ShipmentDelivered::EVENT_TYPE => {
                ShipmentEvent::current_version(event_type)
            }
            _ => None,
        }
    }

    fn from_event(event_type: &str, version: u16, payload: &str) -> Result<Self, CodecError> {
        // The recording aggregate's codec owns the stored shapes and their upcasts; reading the
        // payload any other way would skip them.
        let message = match event_type {
            OrderPlaced::EVENT_TYPE | OrderCancelled::EVENT_TYPE => {
                match OrderEvent::decode(event_type, version, payload)? {
                    OrderEvent::OrderPlaced(placed) => Self::OrderPlaced(placed),
                    OrderEvent::OrderCancelled(cancelled) => Self::OrderCancelled(cancelled),
                    other => return Err(not_answered(other.event_type())),
                }
            }
            PaymentAuthorized::EVENT_TYPE => {
                match PaymentEvent::decode(event_type, version, payload)? {
                    PaymentEvent::PaymentAuthorized(authorized) => {
                        Self::PaymentAuthorized(authorized)
                    }
                    other => return Err(not_answered(other.event_type())),
                }
            }
            ShipmentDispatched::EVENT_TYPE | ShipmentDelivered::EVENT_TYPE => {
                match ShipmentEvent::decode(event_type, version, payload)? {
                    ShipmentEvent::ShipmentDispatched(dispatched) => {
                        Self::ShipmentDispatched(dispatched)
                    }
                    ShipmentEvent::ShipmentDelivered(delivered) => {
                        Self::ShipmentDelivered(delivered)
                    }
                    other => return Err(not_answered(other.event_type())),
                }
            }
            _ => return Err(not_answered(event_type)),
        };
        Ok(message)
    }

    fn from_timeout(command_type: &str, payload: &str) -> Result<Self, CodecError> {
        match command_type {
            TimeoutAwaitingPaymentForOrder::COMMAND_TYPE => {
                decode_command(command_type, payload).map(Self::TimeoutAwaitingPaymentForOrder)
            }
            TimeoutAwaitingDispatchForOrder::COMMAND_TYPE => {
                decode_command(command_type, payload).map(Self::TimeoutAwaitingDispatchForOrder)
            }
            _ => Err(CodecError::UnknownCommandType {
                command_type: command_type.to_owned(),
            }),
        }
    }

    fn message_type(&self) -> &'static str {
        match self {
            Self::OrderPlaced(_) => OrderPlaced::EVENT_TYPE,
            Self::OrderCancelled(_) => OrderCancelled::EVENT_TYPE,
            Self::PaymentAuthorized(_) => PaymentAuthorized::EVENT_TYPE,
            Self::ShipmentDispatched(_) => ShipmentDispatched::EVENT_TYPE,
            Self::ShipmentDelivered(_) => ShipmentDelivered::EVENT_TYPE,
            Self::TimeoutAwaitingPaymentForOrder(_) => TimeoutAwaitingPaymentForOrder::COMMAND_TYPE,
            Self::TimeoutAwaitingDispatchForOrder(_) => {
                TimeoutAwaitingDispatchForOrder::COMMAND_TYPE
            }
        }
    }
}

fn not_answered(event_type: &str) -> CodecError {
    CodecError::UnknownEventType {
        event_type: event_type.to_owned(),
    }
}
