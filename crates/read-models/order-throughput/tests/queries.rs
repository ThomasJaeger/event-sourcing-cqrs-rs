//! The meter's read, in memory and in PostgreSQL 16: one tenant's buckets, in the order of their
//! seconds, whatever order they were written in. The PostgreSQL test needs Docker.

#![allow(
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use kernel::{TenantId, Timestamp};
use order_throughput::{
    OrderThroughputChange, OrderThroughputProjection, OrderThroughputRow, OrderThroughputSql,
    OrderThroughputTables, buckets,
};
use postgres_testing::TestDatabase;
use projection::{Delivery, InMemoryProjectionStore, ProjectionStore};
use projection_postgres::PostgresProjectionStore;
use sqlx::PgPool;
use uuid::Uuid;

fn tenant_b() -> TenantId {
    TenantId::new(Uuid::from_u128(0x3c9e_5a71)).unwrap()
}

fn second(text: &str) -> Timestamp {
    Timestamp::parse(&format!("2026-03-14T{text}Z")).unwrap()
}

fn counted(at: &str, event_name: &'static str) -> OrderThroughputChange {
    OrderThroughputChange {
        second: second(at),
        event_name,
    }
}

/// The default tenant counts a placement, a draft that arrives late for an earlier second, and a
/// shipment, each in its own second. Tenant B counts two events in one second.
fn changes() -> Vec<(TenantId, OrderThroughputChange)> {
    vec![
        (TenantId::DEFAULT, counted("10:00:20", "OrderPlaced")),
        (TenantId::DEFAULT, counted("10:00:05", "OrderDrafted")),
        (TenantId::DEFAULT, counted("10:00:40", "OrderShipped")),
        (tenant_b(), counted("10:00:10", "OrderDrafted")),
        (tenant_b(), counted("10:00:10", "OrderLineAdded")),
    ]
}

async fn write_all<S: ProjectionStore<OrderThroughputProjection>>(store: &S) {
    for (position, (tenant, change)) in (1..).zip(changes()) {
        let delivery = Delivery {
            global_position: position,
            tenant,
            occurred_utc: change.second,
        };
        store.apply(&delivery, &change).await.unwrap();
    }
}

/// The tenants each test reads: both that counted, and one that never did.
fn tenants() -> [TenantId; 3] {
    [
        TenantId::DEFAULT,
        tenant_b(),
        TenantId::new(Uuid::from_u128(0xc3)).unwrap(),
    ]
}

fn bucket(at: &str, count: i64) -> OrderThroughputRow {
    OrderThroughputRow {
        second_utc: second(at),
        count,
    }
}

fn check(answers: &[Vec<OrderThroughputRow>]) {
    assert_eq!(
        answers,
        [
            vec![
                bucket("10:00:05", 1),
                bucket("10:00:20", 1),
                bucket("10:00:40", 1),
            ],
            vec![bucket("10:00:10", 2)],
            vec![],
        ]
    );
}

#[tokio::test]
async fn a_tenants_buckets_read_back_in_second_order_from_memory() {
    let store = InMemoryProjectionStore::<OrderThroughputProjection, OrderThroughputTables>::new();
    write_all(&store).await;
    let answers: Vec<_> = tenants()
        .into_iter()
        .map(|tenant| store.read(|tables| tables.buckets(tenant)).unwrap())
        .collect();
    check(&answers);
}

#[tokio::test]
async fn a_tenants_buckets_read_back_in_second_order_from_postgresql() {
    let database = TestDatabase::start()
        .await
        .expect("PostgreSQL should start");
    let pool = database.pool().clone();
    let store =
        PostgresProjectionStore::<OrderThroughputProjection, OrderThroughputSql>::new(pool.clone());
    write_all(&store).await;
    let unordered = seconds_found_unordered(&pool).await;
    let mut answers = Vec::new();
    for tenant in tenants() {
        answers.push(buckets(&pool, tenant).await);
    }
    database.stop().await.expect("PostgreSQL should stop");
    assert_eq!(
        unordered.unwrap(),
        [second("10:00:20"), second("10:00:05"), second("10:00:40")],
        "PostgreSQL should return the default tenant's buckets in the order they were written \
         when the query names no order, or this test no longer tests the order the query names"
    );
    let answers: Vec<_> = answers.into_iter().map(Result::unwrap).collect();
    check(&answers);
}

// With statistics, PostgreSQL reads a table this small by scanning it, in the order its rows
// were written. Without them it may walk the primary key, which is already in second order and
// would hide a query that names no order.
async fn seconds_found_unordered(pool: &PgPool) -> Result<Vec<Timestamp>, sqlx::Error> {
    sqlx::query("ANALYZE read_models.order_throughput")
        .execute(pool)
        .await?;
    let seconds: Vec<projection_postgres::Timestamptz> = sqlx::query_scalar(
        "SELECT second_utc FROM read_models.order_throughput WHERE tenant_id = $1",
    )
    .bind(TenantId::DEFAULT.as_uuid())
    .fetch_all(pool)
    .await?;
    Ok(seconds.into_iter().map(|instant| instant.0).collect())
}
