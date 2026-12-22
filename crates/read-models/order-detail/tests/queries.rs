//! The detail's three reads, in memory and in PostgreSQL 16: the same header, the lines by line
//! id, the timeline by position, the tenant's rows alone, and the payload as PostgreSQL prints
//! its JSONB. The PostgreSQL tests need Docker.

#![allow(
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use kernel::{TenantId, Timestamp};
use order_detail::{
    OrderDetailEvent, OrderDetailLineRow, OrderDetailProjection, OrderDetailReadError,
    OrderDetailRow, OrderDetailSql, OrderDetailTables, OrderDetailTimelineRow,
};
use postgres_testing::TestDatabase;
use projection::{
    Delivered, Delivery, InMemoryProjectionStore, ProjectedEvent, ProjectionStore, StoredEvent,
    deliver,
};
use projection_postgres::PostgresProjectionStore;
use sales::OrderStatus;
use shared_kernel::{Address, Currency, Money};
use sqlx::PgPool;
use uuid::Uuid;

const ORDER: Uuid = Uuid::from_u128(0x6f2b_1c1e);
const UNHEADED: Uuid = Uuid::from_u128(0x2d8c_4e1a);
const NOBODYS: Uuid = Uuid::from_u128(0x7e7e);
const ANNE: Uuid = Uuid::from_u128(0xa1);
const BOB: Uuid = Uuid::from_u128(0xb2);
const FIRST_LINE: Uuid = Uuid::from_u128(0x01);
const SECOND_LINE: Uuid = Uuid::from_u128(0x02);
const SHIPMENT: Uuid = Uuid::from_u128(0x8e3f);

fn tenant_b() -> TenantId {
    TenantId::new(Uuid::from_u128(0x3c9e_5a71)).unwrap()
}

fn at(text: &str) -> Timestamp {
    Timestamp::parse(text).unwrap()
}

fn usd(amount: &str) -> Money {
    Money::new(amount.parse().unwrap(), Currency::USD)
}

fn address() -> Address {
    Address {
        street: "1 Main Street".to_owned(),
        city: "Springfield".to_owned(),
        postal_code: "12345".to_owned(),
        country: "US".to_owned(),
    }
}

fn drafted(order: Uuid, customer: Uuid) -> (&'static str, String) {
    (
        "OrderDrafted",
        format!(
            r#"{{"order_id":"{order}","customer_id":"{customer}","drafted_utc":"2026-03-14T06:00:00Z","channel":"Api"}}"#
        ),
    )
}

fn line_added(order: Uuid, line: Uuid, sku: &str, amount: &str) -> (&'static str, String) {
    (
        "OrderLineAdded",
        format!(
            r#"{{"order_id":"{order}","line_id":"{line}","sku":"{sku}","quantity":2,"unit_price":{{"amount":{amount},"currency":{{"code":"USD"}}}},"added_utc":"2026-03-14T06:01:00Z"}}"#
        ),
    )
}

fn address_set(order: Uuid) -> (&'static str, String) {
    (
        "ShippingAddressSet",
        format!(
            r#"{{"order_id":"{order}","shipping_address":{{"street":"1 Main Street","city":"Springfield","postal_code":"12345","country":"US"}},"set_utc":"2026-03-14T06:03:00Z"}}"#
        ),
    )
}

fn placed(order: Uuid, customer: Uuid, total: &str) -> (&'static str, String) {
    (
        "OrderPlaced",
        format!(
            r#"{{"order_id":"{order}","customer_id":"{customer}","total":{{"amount":{total},"currency":{{"code":"USD"}}}},"placed_utc":"2026-03-14T06:04:00Z"}}"#
        ),
    )
}

fn scheduled(shipment: Uuid, order: Uuid) -> (&'static str, String) {
    (
        "ShipmentScheduled",
        format!(
            r#"{{"shipment_id":"{shipment}","order_id":"{order}","destination":{{"street":"1 Main Street","city":"Springfield","postal_code":"12345","country":"US"}},"lines":[{{"order_id":"{order}","line_id":"{FIRST_LINE}","sku":"SKU-1001","quantity":2}}],"scheduled_utc":"2026-03-14T07:00:00Z"}}"#
        ),
    )
}

fn dispatched(shipment: Uuid) -> (&'static str, String) {
    (
        "ShipmentDispatched",
        format!(
            r#"{{"shipment_id":"{shipment}","carrier_reference":"UPS-1Z999","dispatched_utc":"2026-03-14T07:10:00Z"}}"#
        ),
    )
}

fn shipped(order: Uuid) -> (&'static str, String) {
    (
        "OrderShipped",
        format!(
            r#"{{"order_id":"{order}","carrier":"UPS","tracking_number":"1Z999","shipped_utc":"2026-03-14T06:05:00Z"}}"#
        ),
    )
}

/// The default tenant's order gets two lines, the later line id first, an address, a placement,
/// a shipment and its dispatch, and is shipped. Tenant B drafts an order of the same id for
/// another customer. The default tenant's second order has a line but no header.
fn history() -> Vec<(TenantId, &'static str, (&'static str, String))> {
    let default = TenantId::DEFAULT;
    vec![
        (default, "2026-03-14T10:00:00Z", drafted(ORDER, ANNE)),
        (
            default,
            "2026-03-14T10:01:00Z",
            line_added(ORDER, SECOND_LINE, "SKU-2002", "7.25"),
        ),
        (
            default,
            "2026-03-14T10:02:00Z",
            line_added(ORDER, FIRST_LINE, "SKU-1001", "12.50"),
        ),
        (default, "2026-03-14T10:03:00Z", address_set(ORDER)),
        (
            default,
            "2026-03-14T10:04:00Z",
            placed(ORDER, ANNE, "39.50"),
        ),
        (default, "2026-03-14T10:05:00Z", scheduled(SHIPMENT, ORDER)),
        (default, "2026-03-14T10:06:00Z", dispatched(SHIPMENT)),
        (default, "2026-03-14T10:07:00.1234567Z", shipped(ORDER)),
        (tenant_b(), "2026-03-14T10:08:00Z", drafted(ORDER, BOB)),
        (
            default,
            "2026-03-14T10:09:00Z",
            line_added(UNHEADED, FIRST_LINE, "SKU-1001", "1"),
        ),
    ]
}

async fn deliver_all<S: ProjectionStore<OrderDetailProjection>>(store: &S) {
    for (position, (tenant, occurred, (event_type, payload))) in (1..).zip(history()) {
        let stored = StoredEvent {
            delivery: Delivery {
                global_position: position,
                tenant,
                occurred_utc: at(occurred),
            },
            event_type,
            event_version: OrderDetailEvent::current_version(event_type).unwrap(),
            payload: &payload,
        };
        let delivered = deliver::<OrderDetailProjection, _>(store, stored)
            .await
            .unwrap();
        assert!(
            matches!(delivered, Delivered::Handled(_)),
            "{event_type} should be handled"
        );
    }
}

/// What a reader asks: each order in each tenant, and an order nobody drafted.
fn lookups() -> Vec<(TenantId, Uuid)> {
    vec![
        (TenantId::DEFAULT, ORDER),
        (tenant_b(), ORDER),
        (TenantId::DEFAULT, UNHEADED),
        (TenantId::DEFAULT, NOBODYS),
    ]
}

type Answer = (
    Option<OrderDetailRow>,
    Vec<OrderDetailLineRow>,
    Vec<OrderDetailTimelineRow>,
);

fn line(order: Uuid, line_id: Uuid, sku: &str, amount: &str) -> OrderDetailLineRow {
    OrderDetailLineRow {
        order_id: order,
        line_id,
        sku: sku.to_owned(),
        quantity: 2,
        unit_price: usd(amount),
    }
}

fn check(answers: &[Answer]) {
    let [shipped, drafted_in_b, unheaded, nobodys] = answers else {
        panic!(
            "four lookups should give four answers, not {}",
            answers.len()
        );
    };

    assert_eq!(
        shipped.0,
        Some(OrderDetailRow {
            order_id: ORDER,
            customer_id: ANNE,
            status: OrderStatus::Shipped,
            placed_utc: Some(at("2026-03-14T06:04:00Z")),
            shipped_utc: Some(at("2026-03-14T06:05:00Z")),
            cancelled_utc: None,
            completed_utc: None,
            returned_utc: None,
            total: Some(usd("39.50")),
            shipping_address: Some(address()),
            last_updated_utc: at("2026-03-14T10:07:00.123456Z"),
        })
    );
    assert_eq!(
        shipped.1,
        [
            line(ORDER, FIRST_LINE, "SKU-1001", "12.50"),
            line(ORDER, SECOND_LINE, "SKU-2002", "7.25"),
        ],
        "lines come back by line id, not in the order they were added"
    );
    let entries: Vec<(i64, &str)> = shipped
        .2
        .iter()
        .map(|entry| (entry.global_position, entry.event_type.as_str()))
        .collect();
    assert_eq!(
        entries,
        [
            (1, "OrderDrafted"),
            (2, "OrderLineAdded"),
            (3, "OrderLineAdded"),
            (4, "ShippingAddressSet"),
            (5, "OrderPlaced"),
            (6, "ShipmentScheduled"),
            (7, "ShipmentDispatched"),
            (8, "OrderShipped"),
        ]
    );
    assert_eq!(
        shipped.2[7].occurred_utc,
        at("2026-03-14T10:07:00.123456Z"),
        "an entry's instant keeps whole microseconds"
    );
    assert_eq!(
        shipped.2[4].payload,
        r#"{"total": {"amount": 39.50, "is_zero": false, "currency": {"code": "USD", "decimal_places": 2}, "is_negative": false}, "order_id": "00000000-0000-0000-0000-00006f2b1c1e", "placed_utc": "2026-03-14T06:04:00Z", "customer_id": "00000000-0000-0000-0000-0000000000a1"}"#,
        "a payload is the codec's JSON as PostgreSQL prints the JSONB it stored"
    );

    assert_eq!(
        drafted_in_b
            .0
            .as_ref()
            .map(|header| (header.customer_id, header.status)),
        Some((BOB, OrderStatus::Draft)),
        "tenant B's order of the same id is its own"
    );
    assert_eq!(drafted_in_b.1, []);
    let entries: Vec<i64> = drafted_in_b
        .2
        .iter()
        .map(|entry| entry.global_position)
        .collect();
    assert_eq!(
        entries,
        [9],
        "tenant B's timeline holds its own entry alone"
    );

    assert_eq!(unheaded.0, None, "a line makes no header");
    assert_eq!(unheaded.1, [line(UNHEADED, FIRST_LINE, "SKU-1001", "1")]);
    let entries: Vec<i64> = unheaded
        .2
        .iter()
        .map(|entry| entry.global_position)
        .collect();
    assert_eq!(entries, [10]);

    assert_eq!(nobodys, &(None, vec![], vec![]));

    // Money compares by value, so the scale is checked on its own: four places, as C#'s decimal
    // reads it from the column.
    let scales: Vec<String> = answers
        .iter()
        .flat_map(|(header, lines, _)| {
            header
                .iter()
                .filter_map(|header| header.total)
                .chain(lines.iter().map(|line| line.unit_price))
                .map(|money| money.amount().to_string())
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(scales, ["39.5000", "12.5000", "7.2500", "1.0000"]);
}

#[tokio::test]
async fn the_detail_reads_an_order_in_memory() {
    let store = InMemoryProjectionStore::<OrderDetailProjection, OrderDetailTables>::new();
    deliver_all(&store).await;
    let answers = store
        .read(|tables| {
            lookups()
                .into_iter()
                .map(|(tenant, order)| {
                    (
                        tables.header(tenant, order),
                        tables.lines(tenant, order),
                        tables.timeline(tenant, order),
                    )
                })
                .collect::<Vec<_>>()
        })
        .unwrap();
    check(&answers);
}

#[tokio::test]
async fn the_detail_reads_an_order_in_postgresql() {
    let database = TestDatabase::start()
        .await
        .expect("PostgreSQL should start");
    let pool = database.pool().clone();
    deliver_all(&PostgresProjectionStore::<
        OrderDetailProjection,
        OrderDetailSql,
    >::new(pool.clone()))
    .await;
    let unordered = lines_found_unordered(&pool).await;
    let mut answers = Vec::new();
    for (tenant, order) in lookups() {
        answers.push(read(&pool, tenant, order).await);
    }
    database.stop().await.expect("PostgreSQL should stop");
    assert_eq!(
        unordered.unwrap(),
        [SECOND_LINE, FIRST_LINE],
        "PostgreSQL should return the order's lines in the order they were written when the \
         query names no order, or this test no longer tests the order the query names"
    );
    let answers: Vec<Answer> = answers.into_iter().map(Result::unwrap).collect();
    check(&answers);
}

// With statistics, PostgreSQL reads a table this small by scanning it, in the order its rows
// were written. Without them it may walk the primary key, which is already in line order and
// would hide a query that names no order.
async fn lines_found_unordered(pool: &PgPool) -> Result<Vec<Uuid>, sqlx::Error> {
    sqlx::query("ANALYZE read_models.order_detail_lines")
        .execute(pool)
        .await?;
    sqlx::query_scalar(
        "SELECT line_id FROM read_models.order_detail_lines WHERE order_id = $1 AND tenant_id = $2",
    )
    .bind(ORDER)
    .bind(TenantId::DEFAULT.as_uuid())
    .fetch_all(pool)
    .await
}

// The projection enters events in position order, so its rows lie in position order until the
// table reuses the space of rows deleted by hand or by a rebuild. These rows are written in
// another order to stand for that, and the timeline must still come back by position.
#[tokio::test]
async fn a_timeline_reads_back_in_position_order_however_its_rows_lie() {
    let database = TestDatabase::start()
        .await
        .expect("PostgreSQL should start");
    let pool = database.pool().clone();
    let written = write_entries(&pool, &[3, 1, 2]).await;
    let unordered = positions_found_unordered(&pool).await;
    let timeline = order_detail::timeline(&pool, TenantId::DEFAULT, ORDER).await;
    database.stop().await.expect("PostgreSQL should stop");
    written.unwrap();
    assert_eq!(
        unordered.unwrap(),
        [3, 1, 2],
        "PostgreSQL should return the entries in the order they were written when the query \
         names no order, or this test no longer tests the order the query names"
    );
    let positions: Vec<i64> = timeline
        .unwrap()
        .iter()
        .map(|entry| entry.global_position)
        .collect();
    assert_eq!(positions, [1, 2, 3]);
}

async fn write_entries(pool: &PgPool, positions: &[i64]) -> Result<(), sqlx::Error> {
    for position in positions {
        sqlx::query(
            "INSERT INTO read_models.order_detail_timeline \
                 (order_id, global_position, event_type, occurred_utc, payload, tenant_id) \
             VALUES ($1, $2, 'OrderCompleted', '2026-03-14T10:00:00Z', \
                     '{\"order_id\": \"00000000-0000-0000-0000-00006f2b1c1e\", \
                       \"completed_utc\": \"2026-03-14T06:07:00Z\"}', $3)",
        )
        .bind(ORDER)
        .bind(position)
        .bind(TenantId::DEFAULT.as_uuid())
        .execute(pool)
        .await?;
    }
    Ok(())
}

async fn positions_found_unordered(pool: &PgPool) -> Result<Vec<i64>, sqlx::Error> {
    sqlx::query("ANALYZE read_models.order_detail_timeline")
        .execute(pool)
        .await?;
    sqlx::query_scalar(
        "SELECT global_position FROM read_models.order_detail_timeline \
         WHERE order_id = $1 AND tenant_id = $2",
    )
    .bind(ORDER)
    .bind(TenantId::DEFAULT.as_uuid())
    .fetch_all(pool)
    .await
}

async fn read(
    pool: &PgPool,
    tenant: TenantId,
    order: Uuid,
) -> Result<Answer, OrderDetailReadError> {
    Ok((
        order_detail::header(pool, tenant, order).await?,
        order_detail::lines(pool, tenant, order).await?,
        order_detail::timeline(pool, tenant, order).await?,
    ))
}

// Only the projection writes these tables, so a row it could not have written was written by hand
// or by a newer edition. The read refuses it, naming the column, rather than show the order wrong.
#[tokio::test]
async fn a_row_the_projection_could_not_have_written_is_refused() {
    let database = TestDatabase::start()
        .await
        .expect("PostgreSQL should start");
    let pool = database.pool().clone();
    let refusals = [
        (
            "Pending",
            Some("1.00"),
            Some("USD"),
            Some("Main"),
            Some("Town"),
        ),
        ("Placed", Some("1.00"), None, None, None),
        ("Placed", Some("1.00"), Some("usd"), None, None),
        ("Draft", None, None, Some("Main"), None),
    ];
    let mut found = Vec::new();
    for (index, (status, amount, currency, street, city)) in (1..).zip(refusals) {
        let order = Uuid::from_u128(index);
        sqlx::query(
            "INSERT INTO read_models.order_detail \
                 (tenant_id, order_id, customer_id, status, total_amount, total_currency, \
                  shipping_address_street, shipping_address_city, shipping_address_postal_code, \
                  shipping_address_country, last_updated_utc) \
             VALUES ($1, $2, $3, $4, CAST($5 AS NUMERIC), $6, $7, $8, '12345', 'US', now())",
        )
        .bind(TenantId::DEFAULT.as_uuid())
        .bind(order)
        .bind(ANNE)
        .bind(status)
        .bind(amount)
        .bind(currency)
        .bind(street)
        .bind(city)
        .execute(&pool)
        .await
        .unwrap();
        found.push(order_detail::header(&pool, TenantId::DEFAULT, order).await);
    }
    sqlx::query(
        "INSERT INTO read_models.order_detail_lines \
             (tenant_id, order_id, line_id, sku, quantity, unit_price_amount, unit_price_currency) \
         VALUES ($1, $2, $3, 'SKU-1001', 1, 1, 'dollars')",
    )
    .bind(TenantId::DEFAULT.as_uuid())
    .bind(ORDER)
    .bind(FIRST_LINE)
    .execute(&pool)
    .await
    .unwrap();
    let line = order_detail::lines(&pool, TenantId::DEFAULT, ORDER).await;
    database.stop().await.expect("PostgreSQL should stop");

    let refused: Vec<(&str, String)> = found
        .into_iter()
        .map(|answer| match answer {
            Err(OrderDetailReadError::Unreadable { column, value, .. }) => (column, value),
            other => panic!("the header should be refused, not read as {other:?}"),
        })
        .collect();
    assert_eq!(
        refused,
        [
            ("status", "Pending".to_owned()),
            ("total_currency", "null".to_owned()),
            ("total_currency", "usd".to_owned()),
            ("shipping_address_city", "null".to_owned()),
        ]
    );
    match line {
        Err(OrderDetailReadError::Unreadable { column, value, .. }) => {
            assert_eq!((column, value.as_str()), ("unit_price_currency", "dollars"));
        }
        other => panic!("the line should be refused, not read as {other:?}"),
    }
}
