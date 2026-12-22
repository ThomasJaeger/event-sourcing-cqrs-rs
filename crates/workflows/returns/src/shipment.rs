//! What the return reads from a shipment: the order it belongs to and its lines as scheduled.

use fulfillment::{Shipment, ShipmentEvent, ShipmentLine};
use process_manager::WorkflowPort;
use uuid::Uuid;

use crate::error::ReturnError;

/// A shipment as the return sees it, folded from the shipment's history. The Shipment's own state
/// keeps only what its decisions read, and the lines are not among them.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct ReturnedShipment {
    pub(crate) order_id: Uuid,
    pub(crate) lines: Vec<ShipmentLine>,
}

impl ReturnedShipment {
    /// Reads the shipment that came back. A shipment with no history fails the delivery. One the
    /// Shipment's own replay refuses, such as an event before the schedule or a second schedule,
    /// never reaches the fold: the port fails the delivery with it.
    pub(crate) async fn read<W: WorkflowPort>(
        shipment_id: Uuid,
        port: &mut W,
    ) -> Result<Self, ReturnError> {
        let history = port.history::<Shipment>(shipment_id).await?;
        Self::fold(history).ok_or(ReturnError::ShipmentNotFound { shipment_id })
    }

    // A history the Shipment replays opens with its one schedule, and nothing it records after
    // that changes the order or the lines.
    fn fold(history: impl IntoIterator<Item = ShipmentEvent>) -> Option<Self> {
        history.into_iter().find_map(|event| match event {
            ShipmentEvent::ShipmentScheduled(scheduled) => Some(Self {
                order_id: scheduled.order_id,
                lines: scheduled.lines,
            }),
            ShipmentEvent::ShipmentDispatched(_)
            | ShipmentEvent::ShipmentDelivered(_)
            | ShipmentEvent::ShipmentReturned(_) => None,
        })
    }
}

// The returns crate does not depend on the shared kernel's Address, so the schedule is read from
// its stored form.
#[cfg(test)]
mod tests {
    use super::*;

    const SCHEDULED: &str = r#"{"shipment_id":"8c3f5a19-7b2e-4d64-a0f1-6e9d3c2b7a58","order_id":"6f2b1c1e-4b8a-4d6e-9a51-0c3f7d2e8a10","destination":{"street":"1 Main St","city":"Smalltown","postal_code":"12345","country":"US"},"lines":[{"order_id":"6f2b1c1e-4b8a-4d6e-9a51-0c3f7d2e8a10","line_id":"0b7e3f9d-2c41-4a8e-b6d5-71f0a9c2e384","sku":"SKU-1001","quantity":2}],"scheduled_utc":"2026-03-14T10:00:00Z"}"#;
    const DISPATCHED: &str = r#"{"shipment_id":"8c3f5a19-7b2e-4d64-a0f1-6e9d3c2b7a58","carrier_reference":"UPS 1Z999AA10123456784","dispatched_utc":"2026-03-15T08:00:00Z"}"#;
    const RETURNED: &str = r#"{"shipment_id":"8c3f5a19-7b2e-4d64-a0f1-6e9d3c2b7a58","reason":"Arrived damaged","returned_utc":"2026-03-25T10:00:00Z"}"#;

    fn event(event_type: &str, payload: &str) -> ShipmentEvent {
        <ShipmentEvent as kernel::EventCodec>::decode(event_type, 1, payload).unwrap()
    }

    #[test]
    fn a_returned_shipment_is_its_order_and_its_lines_as_scheduled() {
        let shipment = ReturnedShipment::fold(vec![
            event("ShipmentScheduled", SCHEDULED),
            event("ShipmentDispatched", DISPATCHED),
            event("ShipmentReturned", RETURNED),
        ])
        .unwrap();
        assert_eq!(
            shipment.order_id,
            Uuid::parse_str("6f2b1c1e-4b8a-4d6e-9a51-0c3f7d2e8a10").unwrap()
        );
        assert_eq!(shipment.lines.len(), 1);
        assert_eq!(shipment.lines[0].sku, "SKU-1001");
        assert_eq!(shipment.lines[0].quantity, 2);
    }

    #[test]
    fn a_shipment_with_no_history_does_not_exist() {
        assert_eq!(ReturnedShipment::fold(Vec::new()), None);
    }
}
