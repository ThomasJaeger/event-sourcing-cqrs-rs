//! The summary's read, in memory and in PostgreSQL 16: the same rows, amounts at the same scale.
//! The PostgreSQL tests need Docker.

#![allow(
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use std::time::Duration;

use customer_summary::{
    CustomerSummaryChange, CustomerSummaryError, CustomerSummaryProjection, CustomerSummaryRow,
    CustomerSummarySql, CustomerSummaryTables, Placement,
};
use kernel::{TenantId, Timestamp};
use postgres_testing::TestDatabase;
use projection::{Delivery, InMemoryProjectionStore, ProjectionStore};
use projection_postgres::PostgresProjectionStore;
use shared_kernel::{Currency, Money};
use sqlx::PgPool;
use uuid::Uuid;

const ANNE: Uuid = Uuid::from_u128(0xa1);
const BOB: Uuid = Uuid::from_u128(0xb2);

fn tenant_b() -> TenantId {
    TenantId::new(Uuid::from_u128(0x3c9e_5a71)).unwrap()
}

fn at(minutes: u64) -> Timestamp {
    Timestamp::parse("2026-03-14T10:00:00Z")
        .unwrap()
        .plus(Duration::from_secs(60 * minutes))
        .unwrap()
}

fn usd(amount: &str) -> Money {
    Money::new(amount.parse().unwrap(), Currency::USD)
}

fn placed(customer: Uuid, order: u128, amount: &str, minutes: u64) -> CustomerSummaryChange {
    CustomerSummaryChange::Place {
        placement: Placement {
            customer_id: customer,
            order_id: Uuid::from_u128(order),
            total: usd(amount),
            placed_utc: at(minutes),
        },
        last_updated_utc: at(minutes + 1),
    }
}

fn cancelled(order: u128, minutes: u64) -> CustomerSummaryChange {
    CustomerSummaryChange::Cancel {
        order_id: Uuid::from_u128(order),
        last_updated_utc: at(minutes),
    }
}

/// Anne places three orders in the default tenant and cancels the second, Bob places one, and in
/// tenant B Anne places one of her own.
fn changes() -> Vec<(TenantId, CustomerSummaryChange)> {
    vec![
        (TenantId::DEFAULT, placed(ANNE, 0x01, "37.50", 0)),
        (TenantId::DEFAULT, placed(ANNE, 0x02, "12", 10)),
        (TenantId::DEFAULT, placed(BOB, 0x03, "8.125", 20)),
        (TenantId::DEFAULT, placed(ANNE, 0x04, "0.00005", 30)),
        (TenantId::DEFAULT, cancelled(0x02, 40)),
        (tenant_b(), placed(ANNE, 0x01, "99", 50)),
    ]
}

async fn write_all<S: ProjectionStore<CustomerSummaryProjection>>(
    store: &S,
    changes: Vec<(TenantId, CustomerSummaryChange)>,
) {
    for (position, (tenant, change)) in (1..).zip(changes) {
        let delivery = Delivery {
            global_position: position,
            tenant,
            occurred_utc: at(100),
        };
        store.apply(&delivery, &change).await.unwrap();
    }
}

/// The summaries each test looks up: each customer in each tenant, and a customer nobody saw.
fn lookups() -> Vec<(TenantId, Uuid)> {
    vec![
        (TenantId::DEFAULT, ANNE),
        (TenantId::DEFAULT, BOB),
        (tenant_b(), ANNE),
        (tenant_b(), BOB),
        (TenantId::DEFAULT, Uuid::from_u128(0xc3)),
    ]
}

fn summary(
    customer: Uuid,
    count: i32,
    amount: &str,
    last_order: u64,
    updated: u64,
) -> CustomerSummaryRow {
    CustomerSummaryRow {
        customer_id: customer,
        order_count: count,
        lifetime_value: usd(amount),
        last_order_utc: at(last_order),
        last_updated_utc: at(updated),
    }
}

fn check(answers: &[Option<CustomerSummaryRow>]) {
    assert_eq!(
        answers,
        [
            Some(summary(ANNE, 2, "37.5001", 30, 40)),
            Some(summary(BOB, 1, "8.125", 20, 21)),
            Some(summary(ANNE, 1, "99", 50, 51)),
            None,
            None,
        ]
    );
    // Money compares by value, so the scale is checked on its own: four places, as C#'s decimal
    // reads it from the column.
    let scales: Vec<String> = answers
        .iter()
        .flatten()
        .map(|row| row.lifetime_value.amount().to_string())
        .collect();
    assert_eq!(scales, ["37.5001", "8.1250", "99.0000"]);
}

#[tokio::test]
async fn the_summary_reads_a_customer_in_memory() {
    let store = InMemoryProjectionStore::<CustomerSummaryProjection, CustomerSummaryTables>::new();
    write_all(&store, changes()).await;
    let answers = store
        .read(|tables| {
            lookups()
                .into_iter()
                .map(|(tenant, customer)| tables.summary_for(tenant, customer))
                .collect::<Vec<_>>()
        })
        .unwrap();
    check(&answers);
}

#[tokio::test]
async fn the_summary_reads_a_customer_in_postgresql() {
    let database = TestDatabase::start()
        .await
        .expect("PostgreSQL should start");
    let pool = database.pool().clone();
    write_all(
        &PostgresProjectionStore::<CustomerSummaryProjection, CustomerSummarySql>::new(
            pool.clone(),
        ),
        changes(),
    )
    .await;
    let mut answers = Vec::new();
    for (tenant, customer) in lookups() {
        answers.push(customer_summary::summary_for(&pool, tenant, customer).await);
    }
    database.stop().await.expect("PostgreSQL should stop");
    let answers: Vec<_> = answers.into_iter().map(Result::unwrap).collect();
    check(&answers);
}

/// One order placed for two customers, Bob's placement first. Each cancellation of the order nets
/// out the record with the lowest customer id: Anne's, then Bob's. C# reads whichever record
/// PostgreSQL returns first, so no specification can hold this; the tests hold the two stores to
/// one choice (ADR 0011).
fn one_order_for_two_customers() -> Vec<(TenantId, CustomerSummaryChange)> {
    vec![
        (TenantId::DEFAULT, placed(BOB, 0x09, "20", 0)),
        (TenantId::DEFAULT, placed(ANNE, 0x09, "10", 10)),
    ]
}

/// The delivery of the log's event at `position`, after the two placements.
fn next(position: i64) -> Delivery {
    Delivery {
        global_position: position,
        tenant: TenantId::DEFAULT,
        occurred_utc: at(100),
    }
}

fn check_the_lowest_customer_goes_first(
    once: &[Option<CustomerSummaryRow>],
    twice: &[Option<CustomerSummaryRow>],
) {
    assert_eq!(
        once,
        [
            Some(summary(ANNE, 0, "0", 10, 20)),
            Some(summary(BOB, 1, "20", 0, 1)),
        ],
        "the first cancellation nets out Anne's record"
    );
    assert_eq!(
        twice,
        [
            Some(summary(ANNE, 0, "0", 10, 20)),
            Some(summary(BOB, 0, "0", 0, 30)),
        ],
        "the second nets out Bob's"
    );
}

#[tokio::test]
async fn one_order_for_two_customers_nets_out_the_lowest_customer_first_in_memory() {
    let store = InMemoryProjectionStore::<CustomerSummaryProjection, CustomerSummaryTables>::new();
    let read = |store: &InMemoryProjectionStore<_, CustomerSummaryTables>| {
        store
            .read(|tables| {
                [ANNE, BOB]
                    .map(|customer| tables.summary_for(TenantId::DEFAULT, customer))
                    .to_vec()
            })
            .unwrap()
    };
    write_all(&store, one_order_for_two_customers()).await;
    store.apply(&next(3), &cancelled(0x09, 20)).await.unwrap();
    let once = read(&store);
    store.apply(&next(4), &cancelled(0x09, 30)).await.unwrap();
    check_the_lowest_customer_goes_first(&once, &read(&store));
}

#[tokio::test]
async fn one_order_for_two_customers_nets_out_the_lowest_customer_first_in_postgresql() {
    let database = TestDatabase::start()
        .await
        .expect("PostgreSQL should start");
    let pool = database.pool().clone();
    let store =
        PostgresProjectionStore::<CustomerSummaryProjection, CustomerSummarySql>::new(pool.clone());
    write_all(&store, one_order_for_two_customers()).await;
    let found_unordered = first_record_found_unordered(&pool).await;
    let cancelled_once = store.apply(&next(3), &cancelled(0x09, 20)).await;
    let once = summaries_of_both(&pool).await;
    let cancelled_twice = store.apply(&next(4), &cancelled(0x09, 30)).await;
    let twice = summaries_of_both(&pool).await;
    database.stop().await.expect("PostgreSQL should stop");
    assert_eq!(
        found_unordered.unwrap(),
        BOB,
        "PostgreSQL should find Bob's record first when the query names no order, or this test \
         no longer tests the order the query names"
    );
    cancelled_once.unwrap();
    cancelled_twice.unwrap();
    let unwrap_all = |answers: Vec<Result<_, _>>| -> Vec<Option<CustomerSummaryRow>> {
        answers.into_iter().map(Result::unwrap).collect()
    };
    check_the_lowest_customer_goes_first(&unwrap_all(once), &unwrap_all(twice));
}

/// The customer whose record of the order PostgreSQL finds first when the query names no order,
/// once the table has statistics. Without them the planner walks the primary key, which lists
/// Anne's record first, and a lookup that named no order would pass this test by luck. With them
/// it scans the table and finds Bob's first, as written, so only the order the lookup names nets
/// out Anne's.
async fn first_record_found_unordered(pool: &PgPool) -> Result<Uuid, sqlx::Error> {
    sqlx::query("ANALYZE read_models.customer_summary_orders")
        .execute(pool)
        .await?;
    sqlx::query_scalar(
        "SELECT customer_id FROM read_models.customer_summary_orders \
         WHERE order_id = $1 AND tenant_id = $2 LIMIT 1",
    )
    .bind(Uuid::from_u128(0x09))
    .bind(TenantId::DEFAULT.as_uuid())
    .fetch_one(pool)
    .await
}

async fn summaries_of_both(
    pool: &PgPool,
) -> Vec<Result<Option<CustomerSummaryRow>, CustomerSummaryError>> {
    let mut answers = Vec::new();
    for customer in [ANNE, BOB] {
        answers.push(customer_summary::summary_for(pool, TenantId::DEFAULT, customer).await);
    }
    answers
}

/// Only the projection writes the table, and it writes a currency code. A row with anything else
/// was written by hand or by a newer edition, and the read refuses it, naming the column.
#[tokio::test]
async fn a_row_no_projection_writes_is_refused() {
    let database = TestDatabase::start()
        .await
        .expect("PostgreSQL should start");
    let pool = database.pool().clone();
    sqlx::query(
        "INSERT INTO read_models.customer_summary \
             (customer_id, order_count, lifetime_value_amount, lifetime_value_currency, \
              last_order_utc, last_updated_utc, tenant_id) \
         VALUES ($1, 1, 37.5, 'usd', now(), now(), $2)",
    )
    .bind(ANNE)
    .bind(TenantId::DEFAULT.as_uuid())
    .execute(&pool)
    .await
    .unwrap();
    let answer = customer_summary::summary_for(&pool, TenantId::DEFAULT, ANNE).await;
    database.stop().await.expect("PostgreSQL should stop");
    match answer {
        Err(CustomerSummaryError::Unreadable { column, value, .. }) => {
            assert_eq!((column, value.as_str()), ("lifetime_value_currency", "usd"));
        }
        other => panic!("expected the row to be refused, got {other:?}"),
    }
}
