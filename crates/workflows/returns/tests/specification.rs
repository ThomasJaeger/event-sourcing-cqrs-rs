//! The return specification is the workflow's acceptance test. Every scenario in it must pass,
//! every rule must be demonstrated, and every event, message and command must be exercised.

use std::path::PathBuf;

use returns::ReturnWorkflow;

#[test]
fn the_return_workflow_satisfies_its_specification() {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../../specs/workflows/return.scenarios.json");
    if let Err(report) = scenarios::verify_process_manager::<ReturnWorkflow>(&path) {
        panic!("{report}");
    }
}
