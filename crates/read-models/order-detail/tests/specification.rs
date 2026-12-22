//! The order detail specification is the read model's acceptance test. Every scenario in it
//! must pass against the tables in memory, every rule must be demonstrated, and every event the
//! detail reads must be written by a passing scenario.

use std::path::PathBuf;

use order_detail::{OrderDetailProjection, OrderDetailTables};
use projection::InMemoryProjectionStore;

#[tokio::test]
async fn the_order_detail_satisfies_its_specification() {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../../specs/read-models/order-detail.scenarios.json");
    let fresh = || async {
        Ok(InMemoryProjectionStore::<
            OrderDetailProjection,
            OrderDetailTables,
        >::new())
    };
    if let Err(report) =
        scenarios::verify_read_model::<OrderDetailProjection, _, _, _>(&path, fresh).await
    {
        panic!("{report}");
    }
}
