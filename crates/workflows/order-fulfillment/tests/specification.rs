//! The order fulfillment specification is the workflow's acceptance test. Every scenario in it
//! must pass, every rule must be pinned by a scenario, and every message, timeout, event and
//! command must be exercised.

use std::path::PathBuf;

use order_fulfillment::OrderFulfillment;

#[test]
fn the_order_fulfillment_workflow_satisfies_its_specification() {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../../specs/workflows/order-fulfillment.scenarios.json");
    if let Err(report) = scenarios::verify_process_manager::<OrderFulfillment>(&path) {
        panic!("{report}");
    }
}
