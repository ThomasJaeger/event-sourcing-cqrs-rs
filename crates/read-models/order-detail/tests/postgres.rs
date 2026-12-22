//! The order detail specification against PostgreSQL 16 with the shared migrations: the SQL,
//! the instants as Npgsql binds them, the payload as JSONB stores it, and the tenant in the keys.
//! Needs Docker.

#![allow(
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use std::path::PathBuf;

use kernel::{EventPayload, TenantId, Timestamp};
use order_detail::{OrderDetailProjection, OrderDetailSql};
use postgres_testing::TestDatabase;
use projection::{Delivery, ProjectionStore, StoredEvent, deliver};
use projection_postgres::PostgresProjectionStore;
use sales::OrderPlaced;
use sqlx::postgres::PgPoolOptions;
use uuid::Uuid;

#[tokio::test]
async fn the_order_detail_satisfies_its_specification_in_postgresql() {
    let database = TestDatabase::start()
        .await
        .expect("PostgreSQL should start");
    let store = PostgresProjectionStore::<OrderDetailProjection, OrderDetailSql>::new(
        database.pool().clone(),
    );
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../../specs/read-models/order-detail.scenarios.json");
    let outcome = scenarios::verify_read_model::<OrderDetailProjection, _, _, _>(&path, || {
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

// C#'s Npgsql sends each statement unprepared, so PostgreSQL fits the bound total to its column
// while it plans, and an overflowing total fails even when no header matches. sqlx prepares the
// statement once per connection, and from the sixth execution PostgreSQL may run it on a generic
// plan, which fits the total only to a row it updates. One connection runs the placement past
// that point, so the refusal has to come from the store's own check.
#[tokio::test]
async fn an_overflowing_total_fails_however_often_the_placement_has_run() {
    let database = TestDatabase::start()
        .await
        .expect("PostgreSQL should start");
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .connect(database.url())
        .await
        .expect("a one-connection pool should connect");
    let store = PostgresProjectionStore::<OrderDetailProjection, OrderDetailSql>::new(pool);

    for position in 1..=8 {
        let payload = placed(Uuid::from_u128(1000 + position as u128), "25.00");
        deliver::<OrderDetailProjection, _>(&store, stored(position, &payload))
            .await
            .expect("a placement whose total fits should be applied");
    }
    let overflowing = placed(Uuid::from_u128(2000), "100000000000000");
    let refused = deliver::<OrderDetailProjection, _>(&store, stored(9, &overflowing)).await;
    let checkpoint = store.checkpoint().await;
    database.stop().await.expect("PostgreSQL should stop");

    assert!(
        refused.is_err(),
        "a total with fifteen integer digits should fail on the ninth run of the statement, as \
         it fails on the first in C#, but the delivery gave {refused:?}"
    );
    assert_eq!(checkpoint.expect("the checkpoint should read"), Some(8));
}

fn placed(order_id: Uuid, total: &str) -> String {
    format!(
        r#"{{"order_id":"{order_id}","customer_id":"a1d4f7c2-93e5-4b0a-8c7d-2e6f1b9a3c55","total":{{"amount":{total},"currency":{{"code":"USD"}}}},"placed_utc":"2026-03-14T06:04:00Z"}}"#
    )
}

fn stored(position: i64, payload: &str) -> StoredEvent<'_> {
    StoredEvent {
        delivery: Delivery {
            global_position: position,
            tenant: TenantId::DEFAULT,
            occurred_utc: Timestamp::parse("2026-03-14T10:00:00Z")
                .expect("the instant should parse"),
        },
        event_type: OrderPlaced::EVENT_TYPE,
        event_version: OrderPlaced::VERSION,
        payload,
    }
}
