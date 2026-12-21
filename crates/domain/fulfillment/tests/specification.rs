//! The Inventory and Shipment specifications are the aggregates' acceptance tests. Every scenario
//! in them must pass, every invariant must be pinned by a rejection, and every command and event
//! must be exercised.

use std::path::PathBuf;

use fulfillment::{Inventory, Shipment};

fn specification(file: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../../specs/fulfillment")
        .join(file)
}

#[test]
fn the_inventory_aggregate_satisfies_its_specification() {
    if let Err(report) = scenarios::verify::<Inventory>(specification("inventory.scenarios.json")) {
        panic!("{report}");
    }
}

#[test]
fn the_shipment_aggregate_satisfies_its_specification() {
    if let Err(report) = scenarios::verify::<Shipment>(specification("shipment.scenarios.json")) {
        panic!("{report}");
    }
}
