//! Which change each event makes to the payment lookup.

use billing::{PaymentAuthorized, PaymentEvent};
use kernel::{CodecError, EventCodec, EventPayload};
use projection::{Delivery, ProjectedEvent, Projection};
use uuid::Uuid;

/// The payment lookup's projection. Its name is the C# projection's, so the two editions share
/// one checkpoint over one table.
#[derive(Debug)]
pub struct OrderIdToPaymentIdProjection;

impl Projection for OrderIdToPaymentIdProjection {
    const NAME: &'static str = "order-id-to-payment-id";

    type Event = OrderIdToPaymentIdEvent;
    type Change = PaymentMapping;

    fn project(event: OrderIdToPaymentIdEvent, _delivery: &Delivery) -> PaymentMapping {
        match event {
            OrderIdToPaymentIdEvent::PaymentAuthorized(authorized) => PaymentMapping {
                order_id: authorized.order_id,
                payment_id: authorized.payment_id,
            },
        }
    }
}

/// Map an order to the payment authorized for it. An order the tenant already maps keeps its
/// first payment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PaymentMapping {
    pub order_id: Uuid,
    pub payment_id: Uuid,
}

/// The one event the lookup reads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OrderIdToPaymentIdEvent {
    PaymentAuthorized(PaymentAuthorized),
}

impl ProjectedEvent for OrderIdToPaymentIdEvent {
    const EVENT_TYPES: &'static [&'static str] = &[PaymentAuthorized::EVENT_TYPE];

    fn current_version(event_type: &str) -> Option<u16> {
        match event_type {
            PaymentAuthorized::EVENT_TYPE => Some(PaymentAuthorized::VERSION),
            _ => None,
        }
    }

    // Read through the Payment's own codec, so an older stored shape arrives upcast.
    fn from_event(event_type: &str, version: u16, payload: &str) -> Result<Self, CodecError> {
        match PaymentEvent::decode(event_type, version, payload)? {
            PaymentEvent::PaymentAuthorized(authorized) => Ok(Self::PaymentAuthorized(authorized)),
            other => Err(CodecError::UnknownEventType {
                event_type: other.event_type().to_owned(),
            }),
        }
    }

    fn event_type(&self) -> &'static str {
        match self {
            Self::PaymentAuthorized(_) => PaymentAuthorized::EVENT_TYPE,
        }
    }
}
