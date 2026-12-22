//! The inventory dashboard specification against PostgreSQL 16 with the shared migrations: the
//! SQL, the columns' limits and precision, and the tenant in every key. Needs Docker.

#![allow(
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use std::path::PathBuf;

use inventory_dashboard::{InventoryDashboardProjection, InventoryDashboardSql};
use postgres_testing::TestDatabase;
use projection_postgres::PostgresProjectionStore;

#[tokio::test]
async fn the_inventory_dashboard_satisfies_its_specification_in_postgresql() {
    let database = TestDatabase::start()
        .await
        .expect("PostgreSQL should start");
    let store = PostgresProjectionStore::<InventoryDashboardProjection, InventoryDashboardSql>::new(
        database.pool().clone(),
    );
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../../specs/read-models/inventory-dashboard.scenarios.json");
    let outcome =
        scenarios::verify_read_model::<InventoryDashboardProjection, _, _, _>(&path, || {
            let store = store.clone();
            async move {
                store.clear().await?;
                Ok(store)
            }
        })
        .await;
    database.stop().await.expect("PostgreSQL should stop");
    if let Err(report) = outcome {
        panic!("{report}");
    }
}
