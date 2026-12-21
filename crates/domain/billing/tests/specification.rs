//! The Payment specification is the aggregate's acceptance test. Every scenario in it must pass,
//! every invariant must be pinned by a rejection, and every command and event must be exercised.

use std::path::PathBuf;

use billing::Payment;

#[test]
fn the_payment_aggregate_satisfies_its_specification() {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../../specs/billing/payment.scenarios.json");
    if let Err(report) = scenarios::verify::<Payment>(&path) {
        panic!("{report}");
    }
}
