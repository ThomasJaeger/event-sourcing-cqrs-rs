//! The order throughput specification against PostgreSQL 16 with the shared migrations: the SQL,
//! the instants as Npgsql binds them, and the tenant in every key. Needs Docker.

#![allow(
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use std::path::PathBuf;

use order_throughput::{OrderThroughputProjection, OrderThroughputSql};
use postgres_testing::TestDatabase;
use projection_postgres::PostgresProjectionStore;

#[tokio::test]
async fn the_order_throughput_meter_satisfies_its_specification_in_postgresql() {
    let database = TestDatabase::start()
        .await
        .expect("PostgreSQL should start");
    let store = PostgresProjectionStore::<OrderThroughputProjection, OrderThroughputSql>::new(
        database.pool().clone(),
    );
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../../specs/read-models/order-throughput.scenarios.json");
    let outcome = scenarios::verify_read_model::<OrderThroughputProjection, _, _, _>(&path, || {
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
