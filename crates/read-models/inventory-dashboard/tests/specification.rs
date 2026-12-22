//! The inventory dashboard specification is the read model's acceptance test. Every scenario in it
//! must pass against the tables in memory, every rule must be demonstrated, and every event the
//! dashboard reads must be written by a passing scenario.

use std::path::PathBuf;

use inventory_dashboard::{InventoryDashboardProjection, InventoryDashboardTables};
use projection::InMemoryProjectionStore;

#[tokio::test]
async fn the_inventory_dashboard_satisfies_its_specification() {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../../specs/read-models/inventory-dashboard.scenarios.json");
    let fresh = || async {
        Ok(InMemoryProjectionStore::<
            InventoryDashboardProjection,
            InventoryDashboardTables,
        >::new())
    };
    if let Err(report) =
        scenarios::verify_read_model::<InventoryDashboardProjection, _, _, _>(&path, fresh).await
    {
        panic!("{report}");
    }
}
