//! Idempotency keys derive from a process manager's stream and step, exactly as C# derives them,
//! so a command sent by either implementation deduplicates against the other's receipts.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use kernel::{StreamId, StreamPrefix, TenantId};
use process_manager::{IdempotencyKey, InvalidKey};
use uuid::Uuid;

const FULFILLMENT: StreamPrefix = StreamPrefix::process_manager("pm-order-fulfillment");
const ORDER: StreamPrefix = StreamPrefix::aggregate("order");

fn order_id() -> Uuid {
    Uuid::parse_str("6f2b1c1e-4b8a-4d6e-9a51-0c3f7d2e8a10").unwrap()
}

fn workflow() -> StreamId {
    StreamId::new(FULFILLMENT, TenantId::DEFAULT, order_id())
}

#[test]
fn a_step_key_is_the_stream_then_the_step() {
    let key = IdempotencyKey::for_step(&workflow(), "authorize-payment").unwrap();
    assert_eq!(
        key.as_str(),
        "pm-order-fulfillment:6f2b1c1e4b8a4d6e9a510c3f7d2e8a10:authorize-payment"
    );
    assert_eq!(key.to_string(), key.as_str());
}

#[test]
fn an_item_key_appends_the_item_in_compact_form() {
    let line = Uuid::parse_str("0b7e4f2a-9c1d-4e8b-a3f6-5d2c8e1b9a47").unwrap();
    let key = IdempotencyKey::for_item(&workflow(), "reserve", line).unwrap();
    assert_eq!(
        key.as_str(),
        "pm-order-fulfillment:6f2b1c1e4b8a4d6e9a510c3f7d2e8a10:reserve:0b7e4f2a9c1d4e8ba3f65d2c8e1b9a47"
    );
}

#[test]
fn a_key_for_another_tenant_carries_the_tenant_segment_of_its_stream() {
    let tenant =
        TenantId::new(Uuid::parse_str("3c9e5a71-0d2f-4b86-9e13-a7c4f2d8b650").unwrap()).unwrap();
    let stream = StreamId::new(FULFILLMENT, tenant, order_id());
    let key = IdempotencyKey::for_step(&stream, "cancel-order").unwrap();
    assert_eq!(
        key.as_str(),
        "pm-order-fulfillment:3c9e5a710d2f4b869e13a7c4f2d8b650:6f2b1c1e4b8a4d6e9a510c3f7d2e8a10:cancel-order"
    );
}

#[test]
fn only_a_process_manager_stream_derives_keys() {
    let order = StreamId::new(ORDER, TenantId::DEFAULT, order_id());
    assert_eq!(
        IdempotencyKey::for_step(&order, "authorize-payment"),
        Err(InvalidKey::NotAProcessManagerStream { stream: order })
    );
}

#[test]
fn a_blank_step_is_refused() {
    for step in ["", "   ", "\t"] {
        assert_eq!(
            IdempotencyKey::for_step(&workflow(), step),
            Err(InvalidKey::BlankStep),
            "accepted {step:?}"
        );
    }
}

#[test]
fn a_key_containing_nul_is_refused() {
    assert_eq!(
        IdempotencyKey::for_step(&workflow(), "re\0serve"),
        Err(InvalidKey::ContainsNul)
    );
}

#[test]
fn the_limit_is_two_hundred_utf8_bytes_not_two_hundred_characters() {
    // The stream and its separator take 54 bytes, which leaves 146 for the step.
    let longest = "a".repeat(146);
    assert_eq!(
        IdempotencyKey::for_step(&workflow(), &longest)
            .unwrap()
            .as_str()
            .len(),
        200
    );

    let one_over = "a".repeat(147);
    assert_eq!(
        IdempotencyKey::for_step(&workflow(), &one_over),
        Err(InvalidKey::TooLong { bytes: 201 })
    );

    // 74 two-byte characters: 128 characters in all, but 202 bytes.
    let accented = "é".repeat(74);
    assert_eq!(
        IdempotencyKey::for_step(&workflow(), &accented),
        Err(InvalidKey::TooLong { bytes: 202 })
    );
}
