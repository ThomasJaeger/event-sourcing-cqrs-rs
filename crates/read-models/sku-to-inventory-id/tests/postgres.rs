//! The SKU lookup against PostgreSQL 16 with the shared migrations: its specification, and the
//! query the workflows ask it. Needs Docker.

#![allow(
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use std::path::PathBuf;
use std::time::Duration;

use kernel::{TenantId, Timestamp};
use postgres_testing::TestDatabase;
use projection::{Delivery, ProjectionStore};
use projection_postgres::PostgresProjectionStore;
use sku_to_inventory_id::{
    SkuLookupError, SkuMapping, SkuToInventoryIdProjection, SkuToInventoryIdSql, inventory_for,
};
use sqlx::postgres::PgPoolOptions;
use uuid::Uuid;

type Store = PostgresProjectionStore<SkuToInventoryIdProjection, SkuToInventoryIdSql>;

#[tokio::test]
async fn the_sku_lookup_satisfies_its_specification_in_postgresql() {
    let database = TestDatabase::start()
        .await
        .expect("PostgreSQL should start");
    let store = Store::new(database.pool().clone());
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../../specs/read-models/sku-to-inventory-id.scenarios.json");
    let outcome =
        scenarios::verify_read_model::<SkuToInventoryIdProjection, _, _, _>(&path, || {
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
async fn a_sku_is_found_only_as_written_and_only_in_its_tenant() {
    let database = TestDatabase::start()
        .await
        .expect("PostgreSQL should start");
    let pool = database.pool().clone();
    let store = Store::new(pool.clone());
    let inventory = Uuid::from_u128(0x4e1c_9b72);
    let other_tenant = TenantId::new(Uuid::from_u128(0x3c9e_5a71)).unwrap();
    let delivery = Delivery {
        global_position: 1,
        tenant: TenantId::DEFAULT,
        occurred_utc: Timestamp::parse("2026-03-14T10:00:00Z").unwrap(),
    };
    store
        .apply(
            &delivery,
            &SkuMapping {
                sku: "SKU-1001".to_owned(),
                inventory_id: inventory,
            },
        )
        .await
        .unwrap();

    let found = inventory_for(&pool, TenantId::DEFAULT, "SKU-1001").await;
    let other_case = inventory_for(&pool, TenantId::DEFAULT, "sku-1001").await;
    let padded = inventory_for(&pool, TenantId::DEFAULT, " SKU-1001").await;
    let elsewhere = inventory_for(&pool, other_tenant, "SKU-1001").await;
    database.stop().await.expect("PostgreSQL should stop");

    assert_eq!(found.unwrap(), Some(inventory));
    assert_eq!(other_case.unwrap(), None);
    assert_eq!(padded.unwrap(), None);
    assert_eq!(elsewhere.unwrap(), None);
}

// The pool points at no server and has never connected, so any answer but BlankSku means the
// lookup tried to query. The short timeout makes that failure quick.
#[tokio::test]
async fn a_blank_sku_is_refused_before_any_query() {
    let pool = PgPoolOptions::new()
        .acquire_timeout(Duration::from_secs(1))
        .connect_lazy("postgres://nobody@127.0.0.1:1/none")
        .unwrap();
    for sku in ["", " ", "\t\r\n", "\u{3000}\u{a0}"] {
        let answer = inventory_for(&pool, TenantId::DEFAULT, sku).await;
        assert!(
            matches!(answer, Err(SkuLookupError::BlankSku)),
            "{sku:?} answered {answer:?}"
        );
    }
}
