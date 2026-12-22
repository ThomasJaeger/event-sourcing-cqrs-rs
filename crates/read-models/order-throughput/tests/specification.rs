//! The order throughput specification is the read model's acceptance test. Every scenario in it
//! must pass against the table in memory, every rule must be demonstrated, and every event the
//! meter counts must be written by a passing scenario.

use std::path::PathBuf;

use order_throughput::{OrderThroughputProjection, OrderThroughputTables};
use projection::InMemoryProjectionStore;

#[tokio::test]
async fn the_order_throughput_meter_satisfies_its_specification() {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../../specs/read-models/order-throughput.scenarios.json");
    let fresh = || async {
        Ok(InMemoryProjectionStore::<
            OrderThroughputProjection,
            OrderThroughputTables,
        >::new())
    };
    if let Err(report) =
        scenarios::verify_read_model::<OrderThroughputProjection, _, _, _>(&path, fresh).await
    {
        panic!("{report}");
    }
}
