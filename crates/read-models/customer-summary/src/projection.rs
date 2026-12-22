//! Which change each event makes to the customer summary.

use kernel::{CodecError, EventCodec, EventPayload, Timestamp};
use projection::{Delivery, ProjectedEvent, Projection};
use sales::{OrderCancelled, OrderEvent, OrderPlaced};
use shared_kernel::Money;
use uuid::Uuid;

/// The customer summary's projection. Its name is the C# projection's, so the two editions share
/// one checkpoint over one table.
#[derive(Debug)]
pub struct CustomerSummaryProjection;

impl Projection for CustomerSummaryProjection {
    const NAME: &'static str = "customer-summary";

    type Event = CustomerSummaryEvent;
    type Change = CustomerSummaryChange;

    fn project(event: CustomerSummaryEvent, delivery: &Delivery) -> CustomerSummaryChange {
        // A summary's last update is system time, the instant the event was recorded. The last
        // order's time is business time, from the payload.
        let last_updated_utc = delivery.occurred_utc;
        match event {
            CustomerSummaryEvent::OrderPlaced(placed) => CustomerSummaryChange::Place {
                placement: Placement {
                    customer_id: placed.customer_id,
                    order_id: placed.order_id,
                    total: placed.total,
                    placed_utc: placed.placed_utc,
                },
                last_updated_utc,
            },
            CustomerSummaryEvent::OrderCancelled(cancelled) => CustomerSummaryChange::Cancel {
                order_id: cancelled.order_id,
                last_updated_utc,
            },
        }
    }
}

/// One change to the customer summary. Neither tells anyone: no page subscribes to the summary,
/// and C# publishes no notification for it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CustomerSummaryChange {
    /// Count a placed order into its customer's summary, opening the summary if the tenant has
    /// none, and record the order's customer and total. An order its customer already has a
    /// record of counts again and keeps its first record, as C#'s two statements leave it. An
    /// amount either column cannot hold fails.
    Place {
        placement: Placement,
        last_updated_utc: Timestamp,
    },
    /// Net a cancelled order out of its customer's summary through the order's record, and
    /// delete the record. An order with no record changes nothing.
    Cancel {
        order_id: Uuid,
        last_updated_utc: Timestamp,
    },
}

/// What a placement records: whose order it is, its total, and when it was placed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Placement {
    pub customer_id: Uuid,
    pub order_id: Uuid,
    pub total: Money,
    pub placed_utc: Timestamp,
}

/// The two Order events the summary reads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CustomerSummaryEvent {
    OrderPlaced(OrderPlaced),
    OrderCancelled(OrderCancelled),
}

impl ProjectedEvent for CustomerSummaryEvent {
    const EVENT_TYPES: &'static [&'static str] =
        &[OrderPlaced::EVENT_TYPE, OrderCancelled::EVENT_TYPE];

    fn current_version(event_type: &str) -> Option<u16> {
        match event_type {
            OrderPlaced::EVENT_TYPE => Some(OrderPlaced::VERSION),
            OrderCancelled::EVENT_TYPE => Some(OrderCancelled::VERSION),
            _ => None,
        }
    }

    // Read through the Order's own codec, so an older stored shape arrives upcast.
    fn from_event(event_type: &str, version: u16, payload: &str) -> Result<Self, CodecError> {
        match OrderEvent::decode(event_type, version, payload)? {
            OrderEvent::OrderPlaced(placed) => Ok(Self::OrderPlaced(placed)),
            OrderEvent::OrderCancelled(cancelled) => Ok(Self::OrderCancelled(cancelled)),
            other => Err(CodecError::UnknownEventType {
                event_type: other.event_type().to_owned(),
            }),
        }
    }

    fn event_type(&self) -> &'static str {
        match self {
            Self::OrderPlaced(_) => OrderPlaced::EVENT_TYPE,
            Self::OrderCancelled(_) => OrderCancelled::EVENT_TYPE,
        }
    }
}
