//! The part of `evolve`'s contract the specifications leave out (ADR 0002). A specification can
//! fail on a `given` that `evolve` refuses but cannot expect the refusal, and every `given` in the
//! Fulfillment files is history today's rules could have written.
//!
//! `evolve` refuses only a stream that makes no sense, a change before creation or a second
//! creation, and the command handler reports that as a corrupt stream. Everything else replays,
//! history written under other rules included, because events are facts (Chapter 11).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use fulfillment::{
    AdjustInventory, Inventory, InventoryAdjusted, InventoryCommand, InventoryCreated,
    InventoryEvent, InventoryReleased, InventoryReserved, ReleaseInventory, ReserveInventory,
    ReturnShipment, Shipment, ShipmentCommand, ShipmentDelivered, ShipmentDispatched,
    ShipmentEvent, ShipmentLine, ShipmentScheduled, ShipmentStatus,
};
use kernel::{Aggregate, DecisionContext, DomainError, Timestamp, UnexpectedEvent};
use shared_kernel::Address;
use uuid::Uuid;

const INVENTORY: Uuid = Uuid::from_u128(0x4e1c9b72_3a5d_4f80_9c6e_2b7d8a1f5e34);
const SHIPMENT: Uuid = Uuid::from_u128(0x8c3f5a19_7b2e_4d64_a0f1_6e9d3c2b7a58);
const ORDER: Uuid = Uuid::from_u128(0x6f2b1c1e_4b8a_4d6e_9a51_0c3f7d2e8a10);
const OTHER_ORDER: Uuid = Uuid::from_u128(0x2d9a7c41_6e3b_4f58_b1c0_8a4e5f6d7b92);
const LINE: Uuid = Uuid::from_u128(0x0b7e3f9d_2c41_4a8e_b6d5_71f0a9c2e384);
const OTHER_LINE: Uuid = Uuid::from_u128(0x5d8c2a17_6e4f_4b93_a1c0_8f2e7d6b4a39);

fn at(text: &str) -> Timestamp {
    Timestamp::parse(text).unwrap()
}

fn context() -> DecisionContext {
    DecisionContext {
        now: at("2026-03-14T10:00:00Z"),
        source: "Api".to_owned(),
    }
}

fn replay<A: Aggregate>(events: &[A::Event]) -> Result<A, UnexpectedEvent> {
    let mut state = A::default();
    for event in events {
        state.evolve(event)?;
    }
    Ok(state)
}

fn created() -> InventoryEvent {
    InventoryEvent::InventoryCreated(InventoryCreated {
        inventory_id: INVENTORY,
        sku: "SKU-1001".to_owned(),
        created_utc: at("2026-03-10T08:00:00Z"),
    })
}

fn adjusted(quantity_delta: i32) -> InventoryEvent {
    InventoryEvent::InventoryAdjusted(InventoryAdjusted {
        inventory_id: INVENTORY,
        sku: "SKU-1001".to_owned(),
        quantity_delta,
        reason: "Received from supplier".to_owned(),
        adjusted_utc: at("2026-03-10T08:05:00Z"),
    })
}

fn reserved(order_id: Uuid, line_id: Uuid, quantity: i32) -> InventoryEvent {
    InventoryEvent::InventoryReserved(InventoryReserved {
        inventory_id: INVENTORY,
        order_id,
        line_id,
        sku: "SKU-1001".to_owned(),
        quantity,
        reserved_utc: at("2026-03-14T09:30:00Z"),
    })
}

fn scheduled() -> ShipmentEvent {
    ShipmentEvent::ShipmentScheduled(ShipmentScheduled {
        shipment_id: SHIPMENT,
        order_id: ORDER,
        destination: Address {
            street: "1 Main St".to_owned(),
            city: "Smalltown".to_owned(),
            postal_code: "12345".to_owned(),
            country: "US".to_owned(),
        },
        lines: vec![ShipmentLine {
            order_id: ORDER,
            line_id: LINE,
            sku: "SKU-1001".to_owned(),
            quantity: 3,
        }],
        scheduled_utc: at("2026-03-14T09:31:00Z"),
    })
}

fn dispatched() -> ShipmentEvent {
    ShipmentEvent::ShipmentDispatched(ShipmentDispatched {
        shipment_id: SHIPMENT,
        carrier_reference: "TRACK-0001".to_owned(),
        dispatched_utc: at("2026-03-16T08:00:00Z"),
    })
}

fn delivered() -> ShipmentEvent {
    ShipmentEvent::ShipmentDelivered(ShipmentDelivered {
        shipment_id: SHIPMENT,
        delivered_utc: at("2026-03-18T17:00:00Z"),
    })
}

#[test]
fn an_inventory_change_before_its_creation_is_refused() {
    assert_eq!(
        replay::<Inventory>(&[adjusted(10)]).unwrap_err(),
        UnexpectedEvent {
            aggregate: "Inventory",
            event_type: "InventoryAdjusted",
            reason: "the inventory has not been created",
        }
    );
}

#[test]
fn a_second_inventory_creation_is_refused() {
    assert_eq!(
        replay::<Inventory>(&[created(), adjusted(10), created()]).unwrap_err(),
        UnexpectedEvent {
            aggregate: "Inventory",
            event_type: "InventoryCreated",
            reason: "the inventory is already created",
        }
    );
}

#[test]
fn a_shipment_change_before_its_schedule_is_refused() {
    assert_eq!(
        replay::<Shipment>(&[dispatched()]).unwrap_err(),
        UnexpectedEvent {
            aggregate: "Shipment",
            event_type: "ShipmentDispatched",
            reason: "the shipment has not been scheduled",
        }
    );
}

#[test]
fn a_second_shipment_schedule_is_refused() {
    assert_eq!(
        replay::<Shipment>(&[scheduled(), dispatched(), scheduled()]).unwrap_err(),
        UnexpectedEvent {
            aggregate: "Shipment",
            event_type: "ShipmentScheduled",
            reason: "the shipment is already scheduled",
        }
    );
}

// The range rule keeps a decided total within 32 bits; history written without it must still
// load, and must not take in more stock.
#[test]
fn a_total_past_32_bits_in_older_history_replays_and_refuses_more_stock() {
    let inventory = replay::<Inventory>(&[created(), adjusted(i32::MAX), adjusted(5)]).unwrap();
    let receive = InventoryCommand::AdjustInventory(AdjustInventory {
        inventory_id: INVENTORY,
        quantity_delta: 1,
        reason: "Received from supplier".to_owned(),
    });
    assert_eq!(
        inventory.decide(&receive, &context()).unwrap_err().code(),
        "quantity_out_of_range"
    );
}

// A line holds one active reservation. History that reserved a line twice keeps the later one:
// the release records that reservation's order, and only its quantity is held back.
#[test]
fn a_line_reserved_twice_in_older_history_holds_the_later_reservation() {
    let inventory = replay::<Inventory>(&[
        created(),
        adjusted(10),
        reserved(ORDER, LINE, 2),
        reserved(OTHER_ORDER, LINE, 3),
    ])
    .unwrap();

    let release = InventoryCommand::ReleaseInventory(ReleaseInventory {
        inventory_id: INVENTORY,
        line_id: LINE,
        reason: "Order cancelled".to_owned(),
    });
    let released = inventory.decide(&release, &context()).unwrap();
    let [InventoryEvent::InventoryReleased(InventoryReleased { order_id, .. })] =
        released.as_slice()
    else {
        panic!("not a single release: {released:?}");
    };
    assert_eq!(*order_id, OTHER_ORDER);

    let reserve_the_rest = InventoryCommand::ReserveInventory(ReserveInventory {
        inventory_id: INVENTORY,
        order_id: ORDER,
        line_id: OTHER_LINE,
        quantity: 7,
    });
    assert!(inventory.decide(&reserve_the_rest, &context()).is_ok());
}

#[test]
fn a_delivery_recorded_without_a_dispatch_still_replays() {
    let shipment = replay::<Shipment>(&[scheduled(), delivered()]).unwrap();
    let return_it = ShipmentCommand::ReturnShipment(ReturnShipment {
        shipment_id: SHIPMENT,
        reason: "Arrived damaged".to_owned(),
    });
    assert!(shipment.decide(&return_it, &context()).is_ok());
}

#[test]
fn a_shipment_tells_the_rules_above_it_where_it_is_and_which_order_it_carries() {
    let unscheduled = replay::<Shipment>(&[]).unwrap();
    assert_eq!((unscheduled.status(), unscheduled.order_id()), (None, None));

    for (history, status) in [
        (vec![scheduled()], ShipmentStatus::Scheduled),
        (vec![scheduled(), dispatched()], ShipmentStatus::Dispatched),
        (
            vec![scheduled(), dispatched(), delivered()],
            ShipmentStatus::Delivered,
        ),
    ] {
        let shipment = replay::<Shipment>(&history).unwrap();
        assert_eq!(shipment.status(), Some(status));
        assert_eq!(shipment.order_id(), Some(ORDER));
    }
}
