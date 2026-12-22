//! What an order tells the rules above it: its status and its customer, as replayed.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use kernel::{Aggregate, Timestamp};
use sales::{Order, OrderCancelled, OrderDrafted, OrderEvent, OrderStatus};
use uuid::Uuid;

const ORDER: Uuid = Uuid::from_u128(0x6f2b1c1e_4b8a_4d6e_9a51_0c3f7d2e8a10);
const CUSTOMER: Uuid = Uuid::from_u128(0xa1d4f7c2_93e5_4b0a_8c7d_2e6f1b9a3c55);

fn at(text: &str) -> Timestamp {
    Timestamp::parse(text).unwrap()
}

fn replay(events: &[OrderEvent]) -> Order {
    let mut order = Order::default();
    for event in events {
        order.evolve(event).unwrap();
    }
    order
}

fn drafted() -> OrderEvent {
    OrderEvent::OrderDrafted(OrderDrafted {
        order_id: ORDER,
        customer_id: CUSTOMER,
        drafted_utc: at("2026-03-14T09:00:00Z"),
        channel: "Api".to_owned(),
    })
}

fn cancelled() -> OrderEvent {
    OrderEvent::OrderCancelled(OrderCancelled {
        order_id: ORDER,
        reason: "Changed my mind".to_owned(),
        issued_by_user_id: CUSTOMER,
        cancelled_utc: at("2026-03-14T09:30:00Z"),
    })
}

#[test]
fn an_order_tells_the_rules_above_it_its_status_and_customer() {
    let undrafted = replay(&[]);
    assert_eq!((undrafted.status(), undrafted.customer_id()), (None, None));

    let draft = replay(&[drafted()]);
    assert_eq!(draft.status(), Some(OrderStatus::Draft));
    assert_eq!(draft.customer_id(), Some(CUSTOMER));

    let cancelled = replay(&[drafted(), cancelled()]);
    assert_eq!(cancelled.status(), Some(OrderStatus::Cancelled));
    assert_eq!(cancelled.customer_id(), Some(CUSTOMER));
}

#[test]
fn a_status_reads_back_from_the_name_it_is_written_by_and_no_other() {
    for status in [
        OrderStatus::Draft,
        OrderStatus::Placed,
        OrderStatus::Cancelled,
        OrderStatus::Shipped,
        OrderStatus::Completed,
    ] {
        assert_eq!(OrderStatus::named(&status.to_string()), Some(status));
    }
    for name in [
        "placed", "PLACED", " Placed", "Placed ", "1", "", "Returned",
    ] {
        assert_eq!(OrderStatus::named(name), None, "{name:?}");
    }
}
