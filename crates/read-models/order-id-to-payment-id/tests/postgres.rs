//! The payment lookup against PostgreSQL 16 with the shared migrations: its specification, and
//! the query the return workflow asks it. Needs Docker.

#![allow(
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use std::path::PathBuf;

use kernel::{TenantId, Timestamp};
use order_id_to_payment_id::{
    OrderIdToPaymentIdProjection, OrderIdToPaymentIdSql, PaymentMapping, payment_for,
};
use postgres_testing::TestDatabase;
use projection::{Delivery, ProjectionStore};
use projection_postgres::PostgresProjectionStore;
use uuid::Uuid;

type Store = PostgresProjectionStore<OrderIdToPaymentIdProjection, OrderIdToPaymentIdSql>;

#[tokio::test]
async fn the_payment_lookup_satisfies_its_specification_in_postgresql() {
    let database = TestDatabase::start()
        .await
        .expect("PostgreSQL should start");
    let store = Store::new(database.pool().clone());
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../../specs/read-models/order-id-to-payment-id.scenarios.json");
    let outcome =
        scenarios::verify_read_model::<OrderIdToPaymentIdProjection, _, _, _>(&path, || {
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

#[tokio::test]
async fn an_order_is_found_only_in_its_tenant() {
    let database = TestDatabase::start()
        .await
        .expect("PostgreSQL should start");
    let pool = database.pool().clone();
    let store = Store::new(pool.clone());
    let order = Uuid::from_u128(0x6f2b_1c1e);
    let payment = Uuid::from_u128(0x5a7d_2e9c);
    let other_tenant = TenantId::new(Uuid::from_u128(0x3c9e_5a71)).unwrap();
    let delivery = Delivery {
        global_position: 1,
        tenant: TenantId::DEFAULT,
        occurred_utc: Timestamp::parse("2026-03-14T10:00:00Z").unwrap(),
    };
    store
        .apply(
            &delivery,
            &PaymentMapping {
                order_id: order,
                payment_id: payment,
            },
        )
        .await
        .unwrap();

    let found = payment_for(&pool, TenantId::DEFAULT, order).await;
    let unknown = payment_for(&pool, TenantId::DEFAULT, Uuid::from_u128(0x1d9e_6b3a)).await;
    let elsewhere = payment_for(&pool, other_tenant, order).await;
    database.stop().await.expect("PostgreSQL should stop");

    assert_eq!(found.unwrap(), Some(payment));
    assert_eq!(unknown.unwrap(), None);
    assert_eq!(elsewhere.unwrap(), None);
}
