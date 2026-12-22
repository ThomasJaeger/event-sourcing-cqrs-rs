//! Which change each event makes to the order detail.

use billing::{PaymentAuthorized, PaymentCaptured, PaymentEvent, PaymentRefunded, PaymentVoided};
use fulfillment::{
    ShipmentDelivered, ShipmentDispatched, ShipmentEvent, ShipmentReturned, ShipmentScheduled,
};
use kernel::{CodecError, EventCodec, EventPayload, Timestamp};
use projection::{Delivery, ProjectedEvent, Projection};
use sales::{
    OrderCancelled, OrderCompleted, OrderDrafted, OrderEvent, OrderLineAdded, OrderLineRemoved,
    OrderPlaced, OrderShipped, OrderStatus, ShippingAddressSet,
};
use shared_kernel::{Address, Money};
use uuid::Uuid;

/// The order detail's projection. Its name is the C# projection's, so the two editions share one
/// checkpoint over the same tables.
#[derive(Debug)]
pub struct OrderDetailProjection;

impl Projection for OrderDetailProjection {
    const NAME: &'static str = "order-detail";

    type Event = OrderDetailEvent;
    type Change = OrderDetailChange;

    fn project(event: OrderDetailEvent, delivery: &Delivery) -> OrderDetailChange {
        let event_type = event.event_type();
        let (order, write) = match event.fact {
            Fact::Order(order) => order_change(order),
            Fact::Shipment(shipment) => shipment_change(shipment),
            Fact::Payment(payment) => payment_change(payment),
        };
        // The entry's time is system time, the instant the event was recorded, which is also
        // when every row the change touches was last updated.
        OrderDetailChange {
            order,
            write,
            entry: TimelineEntry {
                global_position: delivery.global_position,
                event_type,
                occurred_utc: delivery.occurred_utc,
                payload: event.payload,
            },
        }
    }
}

fn order_change(event: OrderEvent) -> (OrderRef, Write) {
    match event {
        OrderEvent::OrderDrafted(drafted) => (
            OrderRef::Order(drafted.order_id),
            Write::Open {
                customer_id: drafted.customer_id,
            },
        ),
        OrderEvent::OrderLineAdded(added) => (
            OrderRef::Order(added.order_id),
            Write::AddLine {
                line_id: added.line_id,
                sku: added.sku,
                quantity: added.quantity,
                unit_price: added.unit_price,
            },
        ),
        OrderEvent::OrderLineRemoved(removed) => (
            OrderRef::Order(removed.order_id),
            Write::RemoveLine {
                line_id: removed.line_id,
            },
        ),
        OrderEvent::ShippingAddressSet(set) => (
            OrderRef::Order(set.order_id),
            Write::SetAddress(set.shipping_address),
        ),
        OrderEvent::OrderPlaced(placed) => (
            OrderRef::Order(placed.order_id),
            Write::Place {
                total: placed.total,
                placed_utc: placed.placed_utc,
            },
        ),
        OrderEvent::OrderShipped(shipped) => (
            OrderRef::Order(shipped.order_id),
            Write::Reach {
                milestone: Milestone::Shipped,
                reached_utc: shipped.shipped_utc,
            },
        ),
        OrderEvent::OrderCancelled(cancelled) => (
            OrderRef::Order(cancelled.order_id),
            Write::Reach {
                milestone: Milestone::Cancelled,
                reached_utc: cancelled.cancelled_utc,
            },
        ),
        OrderEvent::OrderCompleted(completed) => (
            OrderRef::Order(completed.order_id),
            Write::Reach {
                milestone: Milestone::Completed,
                reached_utc: completed.completed_utc,
            },
        ),
    }
}

// A scheduled shipment names its order and is filed under it. The three later events name only
// the shipment.
fn shipment_change(event: ShipmentEvent) -> (OrderRef, Write) {
    match event {
        ShipmentEvent::ShipmentScheduled(scheduled) => (
            OrderRef::Order(scheduled.order_id),
            Write::RecordShipment {
                shipment_id: scheduled.shipment_id,
                scheduled_utc: scheduled.scheduled_utc,
            },
        ),
        ShipmentEvent::ShipmentDispatched(dispatched) => {
            (OrderRef::Shipment(dispatched.shipment_id), Write::Nothing)
        }
        ShipmentEvent::ShipmentDelivered(delivered) => {
            (OrderRef::Shipment(delivered.shipment_id), Write::Nothing)
        }
        ShipmentEvent::ShipmentReturned(returned) => (
            OrderRef::Shipment(returned.shipment_id),
            Write::MarkReturned {
                returned_utc: returned.returned_utc,
            },
        ),
    }
}

// An authorized payment names its order and is filed under it. The three later events name only
// the payment, and change nothing on the header: a payment's state shows in the timeline alone.
fn payment_change(event: PaymentEvent) -> (OrderRef, Write) {
    match event {
        PaymentEvent::PaymentAuthorized(authorized) => (
            OrderRef::Order(authorized.order_id),
            Write::RecordPayment {
                payment_id: authorized.payment_id,
                authorized_utc: authorized.authorized_utc,
            },
        ),
        PaymentEvent::PaymentCaptured(captured) => {
            (OrderRef::Payment(captured.payment_id), Write::Nothing)
        }
        PaymentEvent::PaymentRefunded(refunded) => {
            (OrderRef::Payment(refunded.payment_id), Write::Nothing)
        }
        PaymentEvent::PaymentVoided(voided) => {
            (OrderRef::Payment(voided.payment_id), Write::Nothing)
        }
    }
}

/// One change to the order detail: a write to the order's rows, and an entry in its timeline.
/// Both are made, and the order's page told, once the order is known. An event that names a
/// shipment or a payment the projection never recorded changes nothing and tells nobody.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrderDetailChange {
    pub order: OrderRef,
    pub write: Write,
    pub entry: TimelineEntry,
}

/// How an event names the order its change belongs to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OrderRef {
    /// By the order's id.
    Order(Uuid),
    /// By a shipment, whose order its scheduling recorded.
    Shipment(Uuid),
    /// By a payment, whose order its authorization recorded.
    Payment(Uuid),
}

/// What an event writes besides its timeline entry. Every write to the header stamps it with the
/// instant the event was recorded. A write to a header the tenant does not hold changes nothing,
/// and the entry is still made.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Write {
    /// Open the order's header as a draft. A header the tenant already holds keeps its first
    /// row.
    Open { customer_id: Uuid },
    /// Add a line. A line the order already holds fails the delivery: the aggregate never adds a
    /// line id that is live, and frees it when the line is removed.
    AddLine {
        line_id: Uuid,
        sku: String,
        quantity: i32,
        unit_price: Money,
    },
    /// Remove a line, if the order holds it.
    RemoveLine { line_id: Uuid },
    /// Set the shipping address. The status stays as it was.
    SetAddress(Address),
    /// Mark the order placed, with its total and the business time it was placed.
    Place { total: Money, placed_utc: Timestamp },
    /// Mark the order shipped, cancelled or completed, with the business time it got there.
    Reach {
        milestone: Milestone,
        reached_utc: Timestamp,
    },
    /// Mark the order returned. A return is Fulfillment's, not a Sales status, so the status
    /// stays as it was.
    MarkReturned { returned_utc: Timestamp },
    /// Record which order a shipment serves. A shipment the tenant already recorded keeps its
    /// first order.
    RecordShipment {
        shipment_id: Uuid,
        scheduled_utc: Timestamp,
    },
    /// Record which order a payment pays for. A payment the tenant already recorded keeps its
    /// first order.
    RecordPayment {
        payment_id: Uuid,
        authorized_utc: Timestamp,
    },
    /// Only the timeline entry.
    Nothing,
}

/// A status an order reaches after it is placed, each stamped in its own column. The Order
/// aggregate guards which may follow which, so the header keeps the last one delivered.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Milestone {
    Shipped,
    Cancelled,
    Completed,
}

impl Milestone {
    /// The status the header shows.
    pub fn status(self) -> OrderStatus {
        match self {
            Self::Shipped => OrderStatus::Shipped,
            Self::Cancelled => OrderStatus::Cancelled,
            Self::Completed => OrderStatus::Completed,
        }
    }
}

/// One event in an order's timeline.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TimelineEntry {
    /// The event's position in the log, which orders the timeline.
    pub global_position: i64,
    /// The event's storage name.
    pub event_type: &'static str,
    /// When the event was recorded, from its metadata.
    pub occurred_utc: Timestamp,
    /// The event as its codec writes it today, which for an event stored at an older version is
    /// its upcast shape.
    pub payload: String,
}

/// An event the order detail reads, with the payload its timeline keeps.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrderDetailEvent {
    fact: Fact,
    payload: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Fact {
    Order(OrderEvent),
    Shipment(ShipmentEvent),
    Payment(PaymentEvent),
}

impl ProjectedEvent for OrderDetailEvent {
    const EVENT_TYPES: &'static [&'static str] = &[
        OrderDrafted::EVENT_TYPE,
        OrderLineAdded::EVENT_TYPE,
        OrderLineRemoved::EVENT_TYPE,
        ShippingAddressSet::EVENT_TYPE,
        OrderPlaced::EVENT_TYPE,
        OrderShipped::EVENT_TYPE,
        OrderCancelled::EVENT_TYPE,
        OrderCompleted::EVENT_TYPE,
        ShipmentScheduled::EVENT_TYPE,
        ShipmentDispatched::EVENT_TYPE,
        ShipmentDelivered::EVENT_TYPE,
        ShipmentReturned::EVENT_TYPE,
        PaymentAuthorized::EVENT_TYPE,
        PaymentCaptured::EVENT_TYPE,
        PaymentRefunded::EVENT_TYPE,
        PaymentVoided::EVENT_TYPE,
    ];

    fn current_version(event_type: &str) -> Option<u16> {
        OrderEvent::current_version(event_type)
            .or_else(|| ShipmentEvent::current_version(event_type))
            .or_else(|| PaymentEvent::current_version(event_type))
    }

    // Read through the recording aggregate's own codec, so an older stored shape arrives upcast,
    // then written back through it, as C# serializes the event it read for the timeline. The
    // codec writes every event it reads, so the write never fails where the read succeeded.
    fn from_event(event_type: &str, version: u16, payload: &str) -> Result<Self, CodecError> {
        let fact = if OrderEvent::current_version(event_type).is_some() {
            Fact::Order(OrderEvent::decode(event_type, version, payload)?)
        } else if ShipmentEvent::current_version(event_type).is_some() {
            Fact::Shipment(ShipmentEvent::decode(event_type, version, payload)?)
        } else {
            Fact::Payment(PaymentEvent::decode(event_type, version, payload)?)
        };
        let payload = match &fact {
            Fact::Order(event) => event.encode(),
            Fact::Shipment(event) => event.encode(),
            Fact::Payment(event) => event.encode(),
        }?;
        Ok(Self { fact, payload })
    }

    fn event_type(&self) -> &'static str {
        match &self.fact {
            Fact::Order(event) => event.event_type(),
            Fact::Shipment(event) => event.event_type(),
            Fact::Payment(event) => event.event_type(),
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(
        clippy::unwrap_used,
        reason = "test code: a broken assumption should fail the test at the line that made it"
    )]

    use kernel::TenantId;

    use super::*;

    #[test]
    fn the_detail_reads_every_event_an_order_its_shipment_and_its_payment_record() {
        let mut read: Vec<&str> = OrderDetailEvent::EVENT_TYPES.to_vec();
        let mut recorded: Vec<&str> = [
            OrderEvent::EVENT_TYPES,
            ShipmentEvent::EVENT_TYPES,
            PaymentEvent::EVENT_TYPES,
        ]
        .concat();
        read.sort_unstable();
        recorded.sort_unstable();
        assert_eq!(read, recorded);
        for event_type in OrderDetailEvent::EVENT_TYPES {
            assert!(
                OrderDetailEvent::current_version(event_type).is_some(),
                "{event_type}"
            );
        }
    }

    #[test]
    fn the_timeline_keeps_an_upcast_event_in_its_current_shape() {
        let v1 = r#"{"order_id":"6f2b1c1e-4b8a-4d6e-9a51-0c3f7d2e8a10","customer_id":"a1d4f7c2-93e5-4b0a-8c7d-2e6f1b9a3c55","drafted_utc":"2026-03-14T09:00:00Z"}"#;
        let event = OrderDetailEvent::from_event("OrderDrafted", 1, v1).unwrap();
        assert_eq!(
            event.payload,
            r#"{"order_id":"6f2b1c1e-4b8a-4d6e-9a51-0c3f7d2e8a10","customer_id":"a1d4f7c2-93e5-4b0a-8c7d-2e6f1b9a3c55","drafted_utc":"2026-03-14T09:00:00Z","channel":"unknown"}"#
        );
    }

    #[test]
    fn an_event_is_entered_at_its_position_and_recorded_time() {
        let payload = r#"{"order_id":"6f2b1c1e-4b8a-4d6e-9a51-0c3f7d2e8a10","completed_utc":"2026-03-14T08:00:00Z"}"#;
        let event = OrderDetailEvent::from_event("OrderCompleted", 1, payload).unwrap();
        let recorded = Timestamp::parse("2026-03-14T10:00:00Z").unwrap();
        let change = OrderDetailProjection::project(
            event,
            &Delivery {
                global_position: 7,
                tenant: TenantId::DEFAULT,
                occurred_utc: recorded,
            },
        );
        assert_eq!(
            change.entry,
            TimelineEntry {
                global_position: 7,
                event_type: "OrderCompleted",
                occurred_utc: recorded,
                payload: payload.to_owned(),
            }
        );
        assert_eq!(
            change.write,
            Write::Reach {
                milestone: Milestone::Completed,
                reached_utc: Timestamp::parse("2026-03-14T08:00:00Z").unwrap(),
            }
        );
    }
}
