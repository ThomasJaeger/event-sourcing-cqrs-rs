//! The PostgreSQL projection store against PostgreSQL 16, over a tally table the test creates:
//! each tick adds its amount to a counter's total, a write that is not idempotent on its own, so
//! only the checkpoint keeps a redelivered tick from counting twice.
//!
//! One container serves every check, run one after another, and each check clears the read
//! model first. The container is removed at the end whether or not the checks passed.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use std::future::Future;
use std::num::NonZeroU32;

use event_store_postgres::PostgresEventStore;
use kernel::{
    CodecError, EventMetadata, EventStore, NewEvent, StreamId, StreamPrefix, TenantId, Timestamp,
};
use postgres_testing::TestDatabase;
use projection::columns;
use projection::{
    Applied, CHANNEL, CaughtUp, Delivery, Notification, ProjectedEvent, Projection,
    ProjectionStore, Row, Rows, catch_up,
};
use projection_postgres::{PostgresProjectionStore, SqlTables, Timestamptz};
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::Value;
use sqlx::Row as _;
use sqlx::postgres::{PgConnection, PgListener, PgPool};
use uuid::Uuid;

#[derive(Debug, Deserialize)]
struct Ticked {
    counter_id: Uuid,
    amount: String,
}

#[derive(Debug)]
struct TallyEvent(Ticked);

impl ProjectedEvent for TallyEvent {
    const EVENT_TYPES: &'static [&'static str] = &["Ticked"];

    fn current_version(event_type: &str) -> Option<u16> {
        (event_type == "Ticked").then_some(1)
    }

    fn from_event(event_type: &str, version: u16, payload: &str) -> Result<Self, CodecError> {
        serde_json::from_str(payload)
            .map(Self)
            .map_err(|source| CodecError::MalformedPayload {
                event_type: event_type.to_owned(),
                version,
                source,
            })
    }

    fn event_type(&self) -> &'static str {
        "Ticked"
    }
}

#[derive(Debug, PartialEq)]
struct Add {
    counter_id: Uuid,
    amount: Decimal,
}

struct Tally;

impl Projection for Tally {
    const NAME: &'static str = "test-tally";
    type Event = TallyEvent;
    type Change = Add;

    fn project(event: TallyEvent, _delivery: &Delivery) -> Add {
        Add {
            counter_id: event.0.counter_id,
            amount: event.0.amount.parse().unwrap(),
        }
    }
}

struct TallySql;

impl SqlTables for TallySql {
    type Change = Add;
    const TABLES: &'static [&'static str] = &["read_models.test_tally"];

    async fn write(
        connection: &mut PgConnection,
        tenant: TenantId,
        change: &Add,
    ) -> Result<Option<Notification>, sqlx::Error> {
        sqlx::query(
            "INSERT INTO read_models.test_tally (tenant_id, counter_id, total) \
             VALUES ($1, $2, $3) \
             ON CONFLICT (tenant_id, counter_id) \
             DO UPDATE SET total = test_tally.total + EXCLUDED.total",
        )
        .bind(tenant.as_uuid())
        .bind(change.counter_id)
        .bind(change.amount)
        .execute(connection)
        .await?;
        Ok(Some(ticked()))
    }

    async fn rows(connection: &mut PgConnection) -> Result<Rows, sqlx::Error> {
        let rows = sqlx::query(
            "SELECT tenant_id, counter_id, total::text AS total FROM read_models.test_tally \
             ORDER BY tenant_id, counter_id",
        )
        .fetch_all(connection)
        .await?
        .into_iter()
        .map(|record| {
            let mut row = Row::new();
            row.insert(
                "tenant_id".to_owned(),
                columns::uuid_text(record.get("tenant_id")),
            );
            row.insert(
                "counter_id".to_owned(),
                columns::uuid_text(record.get("counter_id")),
            );
            row.insert("total".to_owned(), Value::String(record.get("total")));
            row
        })
        .collect();
        Ok(Rows::from([("read_models.test_tally".to_owned(), rows)]))
    }
}

type Store = PostgresProjectionStore<Tally, TallySql>;

fn counter() -> Uuid {
    Uuid::from_u128(0x5c0f)
}

fn ticked() -> Notification {
    Notification {
        resource_id: counter().to_string(),
        event_name: "Ticked",
    }
}

fn at(text: &str) -> Timestamp {
    Timestamp::parse(text).unwrap()
}

fn delivery(position: i64) -> Delivery {
    Delivery {
        global_position: position,
        tenant: TenantId::DEFAULT,
        occurred_utc: at("2026-03-14T10:00:00Z"),
    }
}

fn add(amount: &str) -> Add {
    Add {
        counter_id: counter(),
        amount: amount.parse().unwrap(),
    }
}

async fn totals(store: &Store) -> Vec<String> {
    store.rows().await.unwrap()["read_models.test_tally"]
        .iter()
        .map(|row| row["total"].as_str().unwrap().to_owned())
        .collect()
}

async fn fresh(pool: &PgPool) -> Store {
    let store = Store::new(pool.clone());
    store.clear().await.unwrap();
    store
}

#[tokio::test(flavor = "multi_thread")]
async fn the_postgres_projection_store_keeps_the_checkpoint_rule_on_postgresql_16() {
    let database = TestDatabase::start().await.unwrap();
    sqlx::query(
        "CREATE TABLE read_models.test_tally (\
             tenant_id UUID NOT NULL, counter_id UUID NOT NULL, total NUMERIC(18, 4) NOT NULL, \
             PRIMARY KEY (tenant_id, counter_id))",
    )
    .execute(database.pool())
    .await
    .unwrap();
    let failures = run_checks(database.pool()).await;
    database.stop().await.unwrap();
    assert!(
        failures.is_empty(),
        "{} check(s) failed:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

async fn run_checks(pool: &PgPool) -> Vec<String> {
    let mut failures = Vec::new();
    macro_rules! check {
        ($($name:ident),+ $(,)?) => {$(
            if let Err(failure) = isolate($name(pool.clone())).await {
                failures.push(format!("{}: {failure}", stringify!($name)));
            }
        )+};
    }
    check!(
        a_delivery_is_written_with_its_checkpoint_and_the_time_it_succeeded,
        a_redelivery_is_not_applied_twice,
        a_skipped_delivery_leaves_no_checkpoint_row_behind,
        a_write_the_database_refuses_keeps_neither_the_change_nor_the_checkpoint,
        concurrent_deliveries_of_one_event_write_it_once,
        only_a_written_delivery_notifies_its_readers,
        clearing_empties_the_tables_and_forgets_the_checkpoint,
        catching_up_from_the_postgres_log_applies_every_handled_event_once,
        the_in_memory_column_rules_are_the_ones_postgresql_applies,
    );
    failures
}

async fn a_delivery_is_written_with_its_checkpoint_and_the_time_it_succeeded(pool: PgPool) {
    let store = fresh(&pool).await;
    assert_eq!(
        store.apply(&delivery(3), &add("1.5")).await.unwrap(),
        Applied::Written {
            notification: Some(ticked())
        }
    );
    assert_eq!(store.checkpoint().await.unwrap(), Some(3));
    assert_eq!(totals(&store).await, ["1.5000"]);
    let stamped: bool = sqlx::query_scalar(
        "SELECT last_success_utc IS NOT NULL FROM read_models.projection_checkpoints \
         WHERE projection_name = 'test-tally'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(stamped, "a delivered event stamps last_success_utc");
}

async fn a_redelivery_is_not_applied_twice(pool: PgPool) {
    let store = fresh(&pool).await;
    store.apply(&delivery(3), &add("1.5")).await.unwrap();
    assert_eq!(
        store.apply(&delivery(3), &add("1.5")).await.unwrap(),
        Applied::AtOrBelowCheckpoint
    );
    assert_eq!(
        store.apply(&delivery(2), &add("1.5")).await.unwrap(),
        Applied::AtOrBelowCheckpoint
    );
    assert_eq!(totals(&store).await, ["1.5000"]);
}

async fn a_skipped_delivery_leaves_no_checkpoint_row_behind(pool: PgPool) {
    let store = fresh(&pool).await;
    assert_eq!(
        store.apply(&delivery(0), &add("1")).await.unwrap(),
        Applied::AtOrBelowCheckpoint
    );
    assert_eq!(store.checkpoint().await.unwrap(), None);
}

async fn a_write_the_database_refuses_keeps_neither_the_change_nor_the_checkpoint(pool: PgPool) {
    let store = fresh(&pool).await;
    store
        .apply(&delivery(1), &add("99999999999999"))
        .await
        .unwrap();
    let refused = store.apply(&delivery(2), &add("1")).await;
    assert!(refused.is_err(), "NUMERIC(18,4) overflows at 10^14");
    assert_eq!(store.checkpoint().await.unwrap(), Some(1));
    assert_eq!(totals(&store).await, ["99999999999999.0000"]);
}

async fn concurrent_deliveries_of_one_event_write_it_once(pool: PgPool) {
    let store = fresh(&pool).await;
    let racers: Vec<_> = (0..8)
        .map(|_| {
            let store = store.clone();
            tokio::spawn(async move { store.apply(&delivery(5), &add("2")).await.unwrap() })
        })
        .collect();
    let mut written = 0;
    for racer in racers {
        if let Applied::Written { .. } = racer.await.unwrap() {
            written += 1;
        }
    }
    assert_eq!(
        written, 1,
        "the checkpoint lock lets exactly one delivery write"
    );
    assert_eq!(totals(&store).await, ["2.0000"]);
}

// PostgreSQL delivers notifications in commit order, so a marker published last arrives after
// every notification the deliveries made, and one published by mistake shows up before it.
async fn only_a_written_delivery_notifies_its_readers(pool: PgPool) {
    let store = fresh(&pool).await;
    let mut listener = PgListener::connect_with(&pool).await.unwrap();
    listener.listen(CHANNEL).await.unwrap();

    store
        .apply(&delivery(1), &add("99999999999999"))
        .await
        .unwrap();
    // At the checkpoint, and then refused by the column: neither notifies.
    store.apply(&delivery(1), &add("1")).await.unwrap();
    assert!(store.apply(&delivery(2), &add("1")).await.is_err());
    store.apply(&delivery(3), &add("-1")).await.unwrap();
    sqlx::query("SELECT pg_notify($1, 'end')")
        .bind(CHANNEL)
        .execute(&pool)
        .await
        .unwrap();

    let mut payloads = Vec::new();
    loop {
        let notification = listener.recv().await.unwrap();
        assert_eq!(notification.channel(), CHANNEL);
        if notification.payload() == "end" {
            break;
        }
        payloads.push(notification.payload().to_owned());
    }
    let envelope = ticked().envelope("test-tally", TenantId::DEFAULT).unwrap();
    assert_eq!(payloads, [envelope.clone(), envelope]);
}

async fn clearing_empties_the_tables_and_forgets_the_checkpoint(pool: PgPool) {
    let store = fresh(&pool).await;
    store.apply(&delivery(4), &add("3")).await.unwrap();
    store.clear().await.unwrap();
    assert!(totals(&store).await.is_empty());
    assert_eq!(store.checkpoint().await.unwrap(), None);
}

fn stored_event(stream: &StreamId, version: u32, event_type: &str, payload: String) -> NewEvent {
    let event_id = Uuid::new_v4();
    let occurred_utc = at("2026-03-14T10:00:00Z");
    NewEvent {
        stream_id: stream.clone(),
        stream_version: version,
        event_id,
        event_type: event_type.to_owned(),
        event_version: 1,
        payload,
        metadata: EventMetadata {
            event_id,
            correlation_id: event_id,
            causation_id: event_id,
            actor_id: Uuid::from_u128(9),
            source: "tests".to_owned(),
            occurred_utc,
            tenant: TenantId::DEFAULT,
            idempotency_key: None,
            command_fingerprint: None,
        },
        occurred_utc,
    }
}

async fn catching_up_from_the_postgres_log_applies_every_handled_event_once(pool: PgPool) {
    const COUNTER: StreamPrefix = StreamPrefix::aggregate("counter");
    let store = fresh(&pool).await;
    let events = PostgresEventStore::new(pool.clone());
    let stream = StreamId::new(COUNTER, TenantId::DEFAULT, Uuid::new_v4());
    let tick = |amount: &str| format!(r#"{{"counter_id":"{}","amount":"{amount}"}}"#, counter());
    let batch = [
        stored_event(&stream, 1, "Ticked", tick("1")),
        stored_event(&stream, 2, "Ignored", "{}".to_owned()),
        stored_event(&stream, 3, "Ticked", tick("2.25")),
    ];
    events.append(&stream, 0, &batch).await.unwrap();
    let last: i64 = sqlx::query_scalar("SELECT max(global_position) FROM event_store.events")
        .fetch_one(&pool)
        .await
        .unwrap();

    let batches = NonZeroU32::new(2).unwrap();
    let caught_up = catch_up::<Tally, _, _>(&store, &events, batches)
        .await
        .unwrap();
    assert_eq!(
        caught_up,
        CaughtUp {
            position: last,
            written: 2
        }
    );
    assert_eq!(totals(&store).await, ["3.2500"]);
    let again = catch_up::<Tally, _, _>(&store, &events, batches)
        .await
        .unwrap();
    assert_eq!(again.written, 0);
    assert_eq!(totals(&store).await, ["3.2500"]);
}

async fn the_in_memory_column_rules_are_the_ones_postgresql_applies(pool: PgPool) {
    // PostgreSQL's own text of the stored value: sqlx decodes a zero NUMERIC without its scale.
    for text in [
        "30.5",
        "0.00005",
        "-0.00005",
        "0.00004",
        "-0.00004",
        "0",
        "12.34565",
        "99999999999999.9999",
    ] {
        let value: Decimal = text.parse().unwrap();
        let stored: String = sqlx::query_scalar("SELECT CAST(CAST($1 AS NUMERIC(18, 4)) AS TEXT)")
            .bind(value)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(
            stored,
            columns::numeric_18_4(value).unwrap().to_string(),
            "NUMERIC(18,4) of {text}"
        );
    }
    let overflow = sqlx::query_scalar::<_, Decimal>("SELECT CAST($1 AS NUMERIC(18, 4))")
        .bind("99999999999999.99995".parse::<Decimal>().unwrap())
        .fetch_one(&pool)
        .await;
    assert!(overflow.is_err());

    for text in [
        "2026-03-14T10:00:00.1234567Z",
        "2026-03-14T10:00:00.9999999Z",
        "1999-12-31T23:59:59.1234567Z",
        "1969-07-20T20:17:40.0000001Z",
        "0001-01-01T00:00:00Z",
        "0001-01-01T00:00:00.0000001Z",
        "9999-12-31T23:59:59.9999998Z",
        "9999-12-31T23:59:59.9999999Z",
    ] {
        let instant = at(text);
        let Timestamptz(stored) = sqlx::query_scalar("SELECT CAST($1 AS TIMESTAMPTZ)")
            .bind(Timestamptz(instant))
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(
            stored,
            columns::timestamptz(instant),
            "TIMESTAMPTZ of {text}"
        );
    }

    for json in [
        r#"{"order_id":"a","sku":"b","Zeta":1,"alpha":2,"id":3}"#,
        r#"{"a":1,"b":2,"a":3}"#,
        r#" { "lines" : [ {"sku":"S","qty":2} , [] , {} ], "ok":true, "none":null } "#,
        r#"{"total":{"amount":12.50,"currency":{"code":"USD"}},"quantity":-0,"zero":-0.00}"#,
        "[1e2, 1.5E1, 1.55e1, 100e-2, 0.001e2, -2.5e-3, 1e+3, 0e5, 0, -0]",
        "123456789012345678901234567890.0000000000000000000001",
        "1e131071",
        "1e-16383",
        "0e1073741823",
        r#""q\" b\\ s\/ \b\f\n\r\t \u0001\u001f \u007f é \u00e9 😀""#,
        r#"{"é":1,"e":2,"ee":3,"\u00e9":4}"#,
    ] {
        let printed: String = sqlx::query_scalar("SELECT CAST(CAST($1 AS JSONB) AS TEXT)")
            .bind(json)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(printed, columns::jsonb(json).unwrap(), "JSONB of {json}");
    }
    for json in [
        "1e131072",
        "1e-16384",
        "0e1073741824",
        "1e99999999999999999999",
        r#""a\u0000b""#,
        r#"{"a\u0000":1}"#,
        "[1,]",
        "01",
        "\"\\ud83d\"",
    ] {
        let refused = sqlx::query_scalar::<_, String>("SELECT CAST(CAST($1 AS JSONB) AS TEXT)")
            .bind(json)
            .fetch_one(&pool)
            .await;
        assert!(refused.is_err(), "PostgreSQL holds {json} as JSONB");
        assert!(
            columns::jsonb(json).is_err(),
            "the in-memory rule holds {json} as JSONB"
        );
    }
}

// Runs a check in its own task, so its panic becomes a reported failure and the rest still run.
async fn isolate(check: impl Future<Output = ()> + Send + 'static) -> Result<(), String> {
    tokio::spawn(check).await.map_err(|error| {
        if !error.is_panic() {
            return error.to_string();
        }
        let panic = error.into_panic();
        panic
            .downcast_ref::<String>()
            .cloned()
            .or_else(|| panic.downcast_ref::<&str>().map(|text| (*text).to_owned()))
            .unwrap_or_else(|| "the check panicked".to_owned())
    })
}
