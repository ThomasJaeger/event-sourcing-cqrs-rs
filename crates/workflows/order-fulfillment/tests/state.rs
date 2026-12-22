//! What an order's fulfillment tells the order cancellation rule: the shipment it asked for.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use kernel::{StreamId, TenantId};
use order_fulfillment::{
    OrderFulfillment, OrderFulfillmentEvent, OrderFulfillmentStarted, ShipmentSchedulingRequested,
};
use process_manager::{Process, ProcessManager};
use shared_kernel::{Currency, Decimal, Money};
use uuid::Uuid;

const ORDER: Uuid = Uuid::from_u128(0x6f2b1c1e_4b8a_4d6e_9a51_0c3f7d2e8a10);
const PAYMENT: Uuid = Uuid::from_u128(0x3b8e6d24_1f7a_4c59_9e02_5d4a7c1b8f63);
const SHIPMENT: Uuid = Uuid::from_u128(0x8c3f5a19_7b2e_4d64_a0f1_6e9d3c2b7a58);

fn replay(events: Vec<OrderFulfillmentEvent>) -> Process<OrderFulfillment> {
    let stream = StreamId::new(OrderFulfillment::STREAM_PREFIX, TenantId::DEFAULT, ORDER);
    Process::replay(stream, events).unwrap()
}

fn started() -> OrderFulfillmentEvent {
    OrderFulfillmentEvent::OrderFulfillmentStarted(OrderFulfillmentStarted {
        order_id: ORDER,
        order_total: Money::new(Decimal::new(3750, 2), Currency::USD),
        payment_id: PAYMENT,
    })
}

#[test]
fn a_fulfillment_names_the_shipment_it_asked_for_once_it_asked() {
    assert_eq!(replay(Vec::new()).state().shipment_id(), None);
    assert_eq!(replay(vec![started()]).state().shipment_id(), None);

    let requested = replay(vec![
        started(),
        OrderFulfillmentEvent::ShipmentSchedulingRequested(ShipmentSchedulingRequested {
            shipment_id: SHIPMENT,
        }),
    ]);

    assert_eq!(requested.state().shipment_id(), Some(SHIPMENT));
}
