//! Which change each order event makes to the throughput meter.

use std::time::Duration;

use kernel::{CodecError, EventCodec, Timestamp, TimestampError};
use projection::{Delivery, Notification, ProjectedEvent, Projection};
use sales::OrderEvent;

use crate::ORDER_THROUGHPUT_METRICS;

/// How far back from an event's second the meter keeps a tenant's buckets: C#'s
/// `RetentionWindow`.
pub const RETENTION_WINDOW: Duration = Duration::from_secs(300);

/// The order throughput meter's projection. Its name is the C# projection's, so the two editions
/// share one checkpoint over one table.
#[derive(Debug)]
pub struct OrderThroughputProjection;

impl Projection for OrderThroughputProjection {
    const NAME: &'static str = "order-throughput";

    type Event = OrderThroughputEvent;
    type Change = OrderThroughputChange;

    // The bucket is the event's system time, the instant it was recorded, so a replay buckets
    // each event where the original run did. No time in the payload plays a part.
    fn project(event: OrderThroughputEvent, delivery: &Delivery) -> OrderThroughputChange {
        OrderThroughputChange {
            second: delivery.occurred_utc.truncated_to_seconds(),
            event_name: event.event_type(),
        }
    }
}

/// Count one order event into its tenant's bucket for `second`, prune the tenant's buckets more
/// than [`RETENTION_WINDOW`] before that second, and tell the metrics page.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OrderThroughputChange {
    /// The whole second the event occurred in.
    pub second: Timestamp,
    /// The event's storage name, which the notification carries.
    pub event_name: &'static str,
}

impl OrderThroughputChange {
    /// The oldest second the tenant keeps once this event counts: every bucket before it is
    /// pruned, and the bucket at it stays.
    ///
    /// Fails for a second in the first five minutes of year 1, whose window would start before
    /// the first instant a .NET `DateTime` holds. C# throws computing it, and the delivery fails.
    pub fn first_kept_second(&self) -> Result<Timestamp, TimestampError> {
        self.second.minus(RETENTION_WINDOW)
    }

    /// What the metrics page is told: the tenant's throughput changed, and which event changed it.
    pub fn notification(&self) -> Notification {
        Notification {
            resource_id: ORDER_THROUGHPUT_METRICS.to_owned(),
            event_name: self.event_name,
        }
    }
}

/// An event an order recorded. The meter counts every one alike, so it reads them all through the
/// Order's own codec and keeps each whole.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrderThroughputEvent(pub OrderEvent);

impl ProjectedEvent for OrderThroughputEvent {
    const EVENT_TYPES: &'static [&'static str] = OrderEvent::EVENT_TYPES;

    fn current_version(event_type: &str) -> Option<u16> {
        OrderEvent::current_version(event_type)
    }

    // An older stored shape arrives upcast, and one the codec cannot read fails the delivery, as
    // C# fails it before a handler runs.
    fn from_event(event_type: &str, version: u16, payload: &str) -> Result<Self, CodecError> {
        OrderEvent::decode(event_type, version, payload).map(Self)
    }

    fn event_type(&self) -> &'static str {
        self.0.event_type()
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

    // C#'s structural guard, kept here: the meter counts exactly the eight events an order
    // records today. An event the Order gains fails this test, so it joins the meter by decision.
    #[test]
    fn the_meter_counts_exactly_the_eight_order_events() {
        let mut counted = OrderThroughputEvent::EVENT_TYPES.to_vec();
        counted.sort_unstable();
        assert_eq!(
            counted,
            [
                "OrderCancelled",
                "OrderCompleted",
                "OrderDrafted",
                "OrderLineAdded",
                "OrderLineRemoved",
                "OrderPlaced",
                "OrderShipped",
                "ShippingAddressSet",
            ]
        );
    }

    #[test]
    fn an_event_counts_in_the_whole_second_it_occurred_in() {
        let payload = r#"{"order_id":"6f2b1c1e-4b8a-4d6e-9a51-0c3f7d2e8a10","completed_utc":"2026-03-14T06:07:00Z"}"#;
        let event = OrderThroughputEvent::from_event("OrderCompleted", 1, payload).unwrap();
        let delivery = Delivery {
            global_position: 7,
            tenant: TenantId::DEFAULT,
            occurred_utc: Timestamp::parse("2026-03-14T09:15:00.9999999Z").unwrap(),
        };
        let change = OrderThroughputProjection::project(event, &delivery);
        assert_eq!(
            change,
            OrderThroughputChange {
                second: Timestamp::parse("2026-03-14T09:15:00Z").unwrap(),
                event_name: "OrderCompleted",
            }
        );
        assert_eq!(
            change.first_kept_second().unwrap(),
            Timestamp::parse("2026-03-14T09:10:00Z").unwrap()
        );
        assert_eq!(
            change.notification(),
            Notification {
                resource_id: "order-throughput-metrics".to_owned(),
                event_name: "OrderCompleted",
            }
        );
    }

    #[test]
    fn no_window_starts_before_year_one() {
        let change = OrderThroughputChange {
            second: Timestamp::parse("0001-01-01T00:04:59Z").unwrap(),
            event_name: "OrderDrafted",
        };
        assert!(matches!(
            change.first_kept_second(),
            Err(TimestampError::BeforeYearOne { .. })
        ));
    }
}
