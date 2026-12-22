//! Which change each event makes to the order list.

use fulfillment::{ShipmentEvent, ShipmentReturned, ShipmentScheduled};
use kernel::{CodecError, EventCodec, EventPayload, Timestamp};
use projection::{Delivery, ProjectedEvent, Projection};
use sales::{OrderCancelled, OrderCompleted, OrderEvent, OrderPlaced, OrderShipped, OrderStatus};
use shared_kernel::Money;
use uuid::Uuid;

/// The order list's projection. Its name is the C# projection's, so the two editions share one
/// checkpoint over one table.
#[derive(Debug)]
pub struct OrderListProjection;

impl Projection for OrderListProjection {
    const NAME: &'static str = "order-list";

    type Event = OrderListEvent;
    type Change = OrderListChange;

    fn project(event: OrderListEvent, delivery: &Delivery) -> OrderListChange {
        // An instant in the payload is business time. The row's last update is system time, the
        // instant the event was recorded.
        match event {
            OrderListEvent::OrderPlaced(placed) => OrderListChange::List(ListedOrder {
                order_id: placed.order_id,
                customer_id: placed.customer_id,
                total: placed.total,
                placed_utc: placed.placed_utc,
                last_updated_utc: delivery.occurred_utc,
            }),
            OrderListEvent::OrderShipped(shipped) => {
                reach(shipped.order_id, Milestone::Shipped, delivery)
            }
            OrderListEvent::OrderCancelled(cancelled) => {
                reach(cancelled.order_id, Milestone::Cancelled, delivery)
            }
            OrderListEvent::OrderCompleted(completed) => {
                reach(completed.order_id, Milestone::Completed, delivery)
            }
            OrderListEvent::ShipmentScheduled(scheduled) => OrderListChange::RecordShipment {
                shipment_id: scheduled.shipment_id,
                order_id: scheduled.order_id,
                scheduled_utc: scheduled.scheduled_utc,
            },
            OrderListEvent::ShipmentReturned(returned) => OrderListChange::MarkReturned {
                shipment_id: returned.shipment_id,
                returned_utc: returned.returned_utc,
                last_updated_utc: delivery.occurred_utc,
            },
        }
    }
}

fn reach(order_id: Uuid, milestone: Milestone, delivery: &Delivery) -> OrderListChange {
    OrderListChange::Reach {
        order_id,
        milestone,
        last_updated_utc: delivery.occurred_utc,
    }
}

/// One change to the order list.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OrderListChange {
    /// List a placed order as Placed and not returned. An order the tenant already lists keeps
    /// its first row, so a placement delivered again never resets a shipped order to Placed. The
    /// customer the event names is told either way.
    List(ListedOrder),
    /// Set a listed order's status to the milestone it reached. An order the tenant does not
    /// list, such as one cancelled while still a draft, changes nothing and tells nobody.
    Reach {
        order_id: Uuid,
        milestone: Milestone,
        last_updated_utc: Timestamp,
    },
    /// Record which order a shipment serves. A shipment the tenant already recorded keeps its
    /// first order. Nobody is told: no listed row changed.
    RecordShipment {
        shipment_id: Uuid,
        order_id: Uuid,
        scheduled_utc: Timestamp,
    },
    /// Mark returned the order the shipment serves, found through the shipment's record. A
    /// shipment never recorded, or an order never listed, changes nothing and tells nobody.
    MarkReturned {
        shipment_id: Uuid,
        returned_utc: Timestamp,
        last_updated_utc: Timestamp,
    },
}

/// A placed order as the list first shows it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListedOrder {
    pub order_id: Uuid,
    pub customer_id: Uuid,
    pub total: Money,
    pub placed_utc: Timestamp,
    pub last_updated_utc: Timestamp,
}

/// A status an order reaches after it is placed. The Order aggregate guards which may follow
/// which, so the list trusts its events and keeps the last one delivered.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Milestone {
    Shipped,
    Cancelled,
    Completed,
}

impl Milestone {
    /// The status the row shows.
    pub fn status(self) -> OrderStatus {
        match self {
            Self::Shipped => OrderStatus::Shipped,
            Self::Cancelled => OrderStatus::Cancelled,
            Self::Completed => OrderStatus::Completed,
        }
    }

    /// The event that reached it, which names the notification.
    pub fn event_type(self) -> &'static str {
        match self {
            Self::Shipped => OrderShipped::EVENT_TYPE,
            Self::Cancelled => OrderCancelled::EVENT_TYPE,
            Self::Completed => OrderCompleted::EVENT_TYPE,
        }
    }
}

/// The events the order list reads: four from the Order aggregate and two from the Shipment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OrderListEvent {
    OrderPlaced(OrderPlaced),
    OrderShipped(OrderShipped),
    OrderCancelled(OrderCancelled),
    OrderCompleted(OrderCompleted),
    ShipmentScheduled(ShipmentScheduled),
    ShipmentReturned(ShipmentReturned),
}

impl ProjectedEvent for OrderListEvent {
    const EVENT_TYPES: &'static [&'static str] = &[
        OrderPlaced::EVENT_TYPE,
        OrderShipped::EVENT_TYPE,
        OrderCancelled::EVENT_TYPE,
        OrderCompleted::EVENT_TYPE,
        ShipmentScheduled::EVENT_TYPE,
        ShipmentReturned::EVENT_TYPE,
    ];

    fn current_version(event_type: &str) -> Option<u16> {
        match event_type {
            OrderPlaced::EVENT_TYPE => Some(OrderPlaced::VERSION),
            OrderShipped::EVENT_TYPE => Some(OrderShipped::VERSION),
            OrderCancelled::EVENT_TYPE => Some(OrderCancelled::VERSION),
            OrderCompleted::EVENT_TYPE => Some(OrderCompleted::VERSION),
            ShipmentScheduled::EVENT_TYPE => Some(ShipmentScheduled::VERSION),
            ShipmentReturned::EVENT_TYPE => Some(ShipmentReturned::VERSION),
            _ => None,
        }
    }

    // Read through the recording aggregate's own codec, so an older stored shape arrives upcast.
    fn from_event(event_type: &str, version: u16, payload: &str) -> Result<Self, CodecError> {
        match event_type {
            ShipmentScheduled::EVENT_TYPE | ShipmentReturned::EVENT_TYPE => {
                match ShipmentEvent::decode(event_type, version, payload)? {
                    ShipmentEvent::ShipmentScheduled(scheduled) => {
                        Ok(Self::ShipmentScheduled(scheduled))
                    }
                    ShipmentEvent::ShipmentReturned(returned) => {
                        Ok(Self::ShipmentReturned(returned))
                    }
                    other => Err(unread(other.event_type())),
                }
            }
            _ => match OrderEvent::decode(event_type, version, payload)? {
                OrderEvent::OrderPlaced(placed) => Ok(Self::OrderPlaced(placed)),
                OrderEvent::OrderShipped(shipped) => Ok(Self::OrderShipped(shipped)),
                OrderEvent::OrderCancelled(cancelled) => Ok(Self::OrderCancelled(cancelled)),
                OrderEvent::OrderCompleted(completed) => Ok(Self::OrderCompleted(completed)),
                other => Err(unread(other.event_type())),
            },
        }
    }

    fn event_type(&self) -> &'static str {
        match self {
            Self::OrderPlaced(_) => OrderPlaced::EVENT_TYPE,
            Self::OrderShipped(_) => OrderShipped::EVENT_TYPE,
            Self::OrderCancelled(_) => OrderCancelled::EVENT_TYPE,
            Self::OrderCompleted(_) => OrderCompleted::EVENT_TYPE,
            Self::ShipmentScheduled(_) => ShipmentScheduled::EVENT_TYPE,
            Self::ShipmentReturned(_) => ShipmentReturned::EVENT_TYPE,
        }
    }
}

// An event the codec reads but the list does not handle.
fn unread(event_type: &str) -> CodecError {
    CodecError::UnknownEventType {
        event_type: event_type.to_owned(),
    }
}
