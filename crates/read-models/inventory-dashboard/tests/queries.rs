//! The dashboard's two reads, in memory and in PostgreSQL 16: the same rows, in the same order.
//! The PostgreSQL test needs Docker.

#![allow(
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use std::time::Duration;

use inventory_dashboard::{
    InventoryDashboardChange, InventoryDashboardProjection, InventoryDashboardRow,
    InventoryDashboardSql, InventoryDashboardTables, ReservedLine,
};
use kernel::{TenantId, Timestamp};
use postgres_testing::TestDatabase;
use projection::{Delivery, InMemoryProjectionStore, ProjectionStore};
use projection_postgres::PostgresProjectionStore;
use uuid::Uuid;

fn tenant_b() -> TenantId {
    TenantId::new(Uuid::from_u128(0x3c9e_5a71)).unwrap()
}

fn empty_tenant() -> TenantId {
    TenantId::new(Uuid::from_u128(0x5e1d_c0de)).unwrap()
}

/// The tenants each test lists, in the order [`check`] reads their answers.
fn tenants() -> [TenantId; 3] {
    [TenantId::DEFAULT, tenant_b(), empty_tenant()]
}

fn at(minutes: u64) -> Timestamp {
    Timestamp::parse("2026-03-14T10:00:00Z")
        .unwrap()
        .plus(Duration::from_secs(60 * minutes))
        .unwrap()
}

fn listed(inventory: u128, sku: &str, minutes: u64) -> InventoryDashboardChange {
    InventoryDashboardChange::List {
        inventory_id: Uuid::from_u128(inventory),
        sku: sku.to_owned(),
        last_updated_utc: at(minutes),
    }
}

fn adjusted(inventory: u128, delta: i32, minutes: u64) -> InventoryDashboardChange {
    InventoryDashboardChange::Adjust {
        inventory_id: Uuid::from_u128(inventory),
        delta,
        last_updated_utc: at(minutes),
    }
}

/// Three SKUs in the default tenant, listed in an order that is neither their ids' nor their
/// SKUs', one of them adjusted and reserved; and in tenant B one of the same SKUs. Each change
/// with the minute it was recorded.
fn changes() -> Vec<(TenantId, u64, InventoryDashboardChange)> {
    let reserved = InventoryDashboardChange::Reserve {
        line: ReservedLine {
            inventory_id: Uuid::from_u128(0xa2),
            order_id: Uuid::from_u128(0x0d),
            line_id: Uuid::from_u128(0x11),
        },
        quantity: 4,
        reserved_utc: at(4),
        last_updated_utc: at(4),
    };
    vec![
        (TenantId::DEFAULT, 0, listed(0xa1, "SKU-2001", 0)),
        (TenantId::DEFAULT, 1, listed(0xa2, "SKU-1002", 1)),
        (TenantId::DEFAULT, 2, listed(0xa3, "SKU-1001", 2)),
        (TenantId::DEFAULT, 3, adjusted(0xa2, 10, 3)),
        (TenantId::DEFAULT, 4, reserved),
        (tenant_b(), 5, listed(0xb1, "SKU-1001", 5)),
        (tenant_b(), 6, adjusted(0xb1, 7, 6)),
    ]
}

async fn write_all<S: ProjectionStore<InventoryDashboardProjection>>(
    store: &S,
    changes: Vec<(TenantId, u64, InventoryDashboardChange)>,
) {
    for (position, (tenant, minutes, change)) in (1..).zip(changes) {
        let delivery = Delivery {
            global_position: position,
            tenant,
            occurred_utc: at(minutes),
        };
        store.apply(&delivery, &change).await.unwrap();
    }
}

/// The SKUs each test looks up, matched exactly as written: case and spaces count, and so does
/// the tenant.
fn lookups() -> Vec<(TenantId, &'static str)> {
    vec![
        (TenantId::DEFAULT, "SKU-1002"),
        (TenantId::DEFAULT, "sku-1002"),
        (TenantId::DEFAULT, " SKU-1002"),
        (TenantId::DEFAULT, "SKU-9999"),
        (tenant_b(), "SKU-1001"),
        (tenant_b(), "SKU-1002"),
    ]
}

fn row(
    inventory: u128,
    sku: &str,
    on_hand_quantity: i32,
    reserved_quantity: i32,
    minutes: u64,
) -> InventoryDashboardRow {
    InventoryDashboardRow {
        inventory_id: Uuid::from_u128(inventory),
        sku: sku.to_owned(),
        on_hand_quantity,
        reserved_quantity,
        last_updated_utc: at(minutes),
    }
}

/// What each store answered: every tenant's list, then every lookup.
struct Answers {
    all: Vec<Vec<InventoryDashboardRow>>,
    lookups: Vec<Option<InventoryDashboardRow>>,
}

fn check(answers: &Answers) {
    assert_eq!(
        answers.all[0],
        [
            row(0xa3, "SKU-1001", 0, 0, 2),
            row(0xa2, "SKU-1002", 10, 4, 4),
            row(0xa1, "SKU-2001", 0, 0, 0),
        ],
        "the default tenant's SKUs, in SKU order"
    );
    assert_eq!(answers.all[1], [row(0xb1, "SKU-1001", 7, 0, 6)]);
    assert!(answers.all[2].is_empty(), "a tenant with no inventory");
    assert_eq!(
        answers.lookups,
        [
            Some(row(0xa2, "SKU-1002", 10, 4, 4)),
            None,
            None,
            None,
            Some(row(0xb1, "SKU-1001", 7, 0, 6)),
            None,
        ]
    );
}

#[tokio::test]
async fn the_dashboard_reads_a_tenants_skus_in_memory() {
    let store =
        InMemoryProjectionStore::<InventoryDashboardProjection, InventoryDashboardTables>::new();
    write_all(&store, changes()).await;
    let answers = store
        .read(|tables| Answers {
            all: tenants()
                .into_iter()
                .map(|tenant| tables.all(tenant))
                .collect(),
            lookups: lookups()
                .into_iter()
                .map(|(tenant, sku)| tables.by_sku(tenant, sku))
                .collect(),
        })
        .unwrap();
    check(&answers);
}

#[tokio::test]
async fn the_dashboard_reads_a_tenants_skus_in_postgresql() {
    let database = TestDatabase::start()
        .await
        .expect("PostgreSQL should start");
    let pool = database.pool().clone();
    write_all(
        &PostgresProjectionStore::<InventoryDashboardProjection, InventoryDashboardSql>::new(
            pool.clone(),
        ),
        changes(),
    )
    .await;

    let mut all = Vec::new();
    for tenant in tenants() {
        all.push(inventory_dashboard::all(&pool, tenant).await);
    }
    let mut found = Vec::new();
    for (tenant, sku) in lookups() {
        found.push(inventory_dashboard::by_sku(&pool, tenant, sku).await);
    }
    database.stop().await.expect("PostgreSQL should stop");

    check(&Answers {
        all: all.into_iter().map(Result::unwrap).collect(),
        lookups: found.into_iter().map(Result::unwrap).collect(),
    });
}

/// The list's order is the database's, as C#'s statement leaves it. Under the test cluster's ICU
/// `en-US` collation `sku-1001` sorts before `SKU-2002`; the tables in memory order by byte and put
/// `SKU-2002` first (ADR 0011).
#[tokio::test]
async fn the_list_follows_the_databases_collation_where_memory_follows_bytes() {
    let changes = || {
        vec![
            (TenantId::DEFAULT, 0, listed(0xc1, "SKU-2002", 0)),
            (TenantId::DEFAULT, 1, listed(0xc2, "sku-1001", 1)),
        ]
    };
    let skus = |rows: Vec<InventoryDashboardRow>| -> Vec<String> {
        rows.into_iter().map(|row| row.sku).collect()
    };

    let memory =
        InMemoryProjectionStore::<InventoryDashboardProjection, InventoryDashboardTables>::new();
    write_all(&memory, changes()).await;
    let in_memory = memory.read(|tables| tables.all(TenantId::DEFAULT)).unwrap();

    let database = TestDatabase::start()
        .await
        .expect("PostgreSQL should start");
    let pool = database.pool().clone();
    write_all(
        &PostgresProjectionStore::<InventoryDashboardProjection, InventoryDashboardSql>::new(
            pool.clone(),
        ),
        changes(),
    )
    .await;
    let in_postgresql = inventory_dashboard::all(&pool, TenantId::DEFAULT).await;
    database.stop().await.expect("PostgreSQL should stop");

    assert_eq!(skus(in_postgresql.unwrap()), ["sku-1001", "SKU-2002"]);
    assert_eq!(skus(in_memory), ["SKU-2002", "sku-1001"]);
}
