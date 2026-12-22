//! A page of the order list, in memory and in PostgreSQL 16: the same rows in the same order,
//! with C#'s clamp. The PostgreSQL test needs Docker.

#![allow(
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use std::time::Duration;

use kernel::{TenantId, Timestamp};
use order_list::{
    ListedOrder, OrderListChange, OrderListProjection, OrderListRow, OrderListSql, OrderListTables,
    PAGE_LIMIT,
};
use postgres_testing::TestDatabase;
use projection::{Delivery, InMemoryProjectionStore, ProjectionStore};
use projection_postgres::PostgresProjectionStore;
use sales::OrderStatus;
use shared_kernel::{Currency, Decimal, Money};
use uuid::Uuid;

/// The pages each test asks for, by offset and limit.
const CASES: [(i32, i32); 9] = [
    (0, 10),
    (0, 2),
    (2, 2),
    (4, 2),
    (-3, 2),
    (0, 0),
    (0, -1),
    (10, 5),
    (1, 3),
];

fn tenant_b() -> TenantId {
    TenantId::new(Uuid::from_u128(0x3c9e_5a71)).unwrap()
}

fn crowded_tenant() -> TenantId {
    TenantId::new(Uuid::from_u128(0x5e1d_c0de)).unwrap()
}

fn at(minutes: u64) -> Timestamp {
    Timestamp::parse("2026-03-14T10:00:00Z")
        .unwrap()
        .plus(Duration::from_secs(60 * minutes))
        .unwrap()
}

fn listed(order: u128, customer: u128, minutes: u64) -> ListedOrder {
    ListedOrder {
        order_id: Uuid::from_u128(order),
        customer_id: Uuid::from_u128(customer),
        total: Money::new(Decimal::new(2550, 2), Currency::new("USD").unwrap()),
        placed_utc: at(minutes),
        last_updated_utc: at(minutes),
    }
}

/// Five orders in the default tenant, two of them placed in the same minute, one in tenant B,
/// and more than a page's worth in a third tenant.
fn orders() -> Vec<(TenantId, ListedOrder)> {
    let mut orders = vec![
        (TenantId::DEFAULT, listed(0xa1, 0xc1, 0)),
        (TenantId::DEFAULT, listed(0xa2, 0xc2, 2)),
        (TenantId::DEFAULT, listed(0xa3, 0xc1, 1)),
        (TenantId::DEFAULT, listed(0xa4, 0xc2, 2)),
        (TenantId::DEFAULT, listed(0xa5, 0xc1, 3)),
        (tenant_b(), listed(0xb1, 0xc1, 9)),
    ];
    let crowd = u128::try_from(PAGE_LIMIT).unwrap() + 5;
    orders.extend((0..crowd).map(|n| (crowded_tenant(), listed(0x1000 + n, 0xc3, 0))));
    orders
}

/// The default tenant's orders, newest first: minute 3, then the two from minute 2 with the
/// higher id first, then minutes 1 and 0.
fn newest_first() -> Vec<Uuid> {
    [0xa5, 0xa4, 0xa2, 0xa3, 0xa1]
        .into_iter()
        .map(Uuid::from_u128)
        .collect()
}

fn expected(offset: i32, limit: i32) -> Vec<Uuid> {
    let skip = usize::try_from(offset.max(0)).unwrap();
    let take = usize::try_from(limit.clamp(0, PAGE_LIMIT)).unwrap();
    newest_first().into_iter().skip(skip).take(take).collect()
}

async fn write_all<S: ProjectionStore<OrderListProjection>>(store: &S) {
    for (position, (tenant, order)) in (1..).zip(orders()) {
        let delivery = Delivery {
            global_position: position,
            tenant,
            occurred_utc: order.placed_utc,
        };
        store
            .apply(&delivery, &OrderListChange::List(order))
            .await
            .unwrap();
    }
}

fn ids(rows: &[OrderListRow]) -> Vec<Uuid> {
    rows.iter().map(|row| row.order_id).collect()
}

/// What every page must hold, given each case's answer and the answers for the crowded tenant
/// and tenant B.
fn check(pages: &[Vec<OrderListRow>], crowded: &[OrderListRow], in_b: &[OrderListRow]) {
    for ((offset, limit), page) in CASES.into_iter().zip(pages) {
        assert_eq!(
            ids(page),
            expected(offset, limit),
            "offset {offset}, limit {limit}"
        );
    }
    assert_eq!(
        pages[0][0],
        OrderListRow {
            order_id: Uuid::from_u128(0xa5),
            customer_id: Uuid::from_u128(0xc1),
            status: OrderStatus::Placed,
            total: Money::new(Decimal::new(2550, 2), Currency::new("USD").unwrap()),
            placed_utc: at(3),
            last_updated_utc: at(3),
            is_returned: false,
            returned_utc: None,
        }
    );
    assert_eq!(
        crowded.len(),
        usize::try_from(PAGE_LIMIT).unwrap(),
        "a page holds no more than the clamp"
    );
    assert_eq!(ids(in_b), [Uuid::from_u128(0xb1)]);
}

#[tokio::test]
async fn a_page_lists_a_tenants_orders_newest_first_in_memory() {
    let store = InMemoryProjectionStore::<OrderListProjection, OrderListTables>::new();
    write_all(&store).await;
    let page = |tenant: TenantId, offset: i32, limit: i32| {
        store
            .read(|tables| tables.page(tenant, offset, limit))
            .unwrap()
    };

    let pages: Vec<_> = CASES
        .into_iter()
        .map(|(offset, limit)| page(TenantId::DEFAULT, offset, limit))
        .collect();
    let crowded = page(crowded_tenant(), 0, 1_000);
    let in_b = page(tenant_b(), 0, 10);

    check(&pages, &crowded, &in_b);
}

#[tokio::test]
async fn a_page_lists_a_tenants_orders_newest_first_in_postgresql() {
    let database = TestDatabase::start()
        .await
        .expect("PostgreSQL should start");
    let pool = database.pool().clone();
    write_all(&PostgresProjectionStore::<OrderListProjection, OrderListSql>::new(pool.clone()))
        .await;

    let mut pages = Vec::new();
    for (offset, limit) in CASES {
        pages.push(order_list::page(&pool, TenantId::DEFAULT, offset, limit).await);
    }
    let crowded = order_list::page(&pool, crowded_tenant(), 0, 1_000).await;
    let in_b = order_list::page(&pool, tenant_b(), 0, 10).await;
    database.stop().await.expect("PostgreSQL should stop");

    let pages: Vec<_> = pages.into_iter().map(Result::unwrap).collect();
    check(&pages, &crowded.unwrap(), &in_b.unwrap());
}
