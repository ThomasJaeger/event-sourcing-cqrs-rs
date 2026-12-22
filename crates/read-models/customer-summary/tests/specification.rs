//! The customer summary specification is the read model's acceptance test. Every scenario in it
//! must pass against the tables in memory, every rule must be demonstrated, and every event the
//! summary reads must be written by a passing scenario.

use std::path::PathBuf;

use customer_summary::{CustomerSummaryProjection, CustomerSummaryTables};
use projection::InMemoryProjectionStore;

#[tokio::test]
async fn the_customer_summary_satisfies_its_specification() {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../../specs/read-models/customer-summary.scenarios.json");
    let fresh = || async {
        Ok(InMemoryProjectionStore::<
            CustomerSummaryProjection,
            CustomerSummaryTables,
        >::new())
    };
    if let Err(report) =
        scenarios::verify_read_model::<CustomerSummaryProjection, _, _, _>(&path, fresh).await
    {
        panic!("{report}");
    }
}
