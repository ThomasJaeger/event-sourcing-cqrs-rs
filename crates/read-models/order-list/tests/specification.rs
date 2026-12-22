//! The order list specification is the read model's acceptance test. Every scenario in it must
//! pass against the tables in memory, every rule must be demonstrated, and every event the list
//! reads must be written by a passing scenario.

use std::path::PathBuf;

use order_list::{OrderListProjection, OrderListTables};
use projection::InMemoryProjectionStore;

#[tokio::test]
async fn the_order_list_satisfies_its_specification() {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../../specs/read-models/order-list.scenarios.json");
    let fresh = || async {
        Ok(InMemoryProjectionStore::<
            OrderListProjection,
            OrderListTables,
        >::new())
    };
    if let Err(report) =
        scenarios::verify_read_model::<OrderListProjection, _, _, _>(&path, fresh).await
    {
        panic!("{report}");
    }
}
