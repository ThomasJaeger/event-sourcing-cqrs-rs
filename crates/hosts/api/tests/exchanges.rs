//! The API answers `specs/api/exchanges.json` on every provider, exchange by exchange, as the C#
//! replay holds C#'s Api to the same file: each scenario from empty tables seeded with its given
//! rows, each answer's status, Content-Type and body compared member by member in order with numbers
//! by their text, and the events the scenario stored compared at its end. A "csharp" entry is C#'s
//! answer and plays no part here.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use std::collections::BTreeMap;
use std::fmt;
use std::str::FromStr;

use api::{Api, SigningKey, router};
use aws_sdk_dynamodb::types::AttributeValue;
use axum::Router;
use axum::body::Body;
use axum::http::{Request, header};
use commerce::{Commerce, PostgresAdapters, SeparateLogAdapters, SqlServerAdapters};
use dynamodb_testing::{CREDENTIAL, Item, Table};
use event_store_dynamodb::{DynamoDbConnection, DynamoDbEventStore, DynamoDbSettings, provision};
use event_store_kurrent::{KurrentConnection, KurrentEventStore, KurrentSettings};
use event_store_postgres::migrate;
use event_store_sqlserver::SqlServerPool;
use kernel::SystemClock;
use kurrent_testing::KurrentNode;
use kurrentdb::{EventData, ReadAllOptions, StreamPosition, SubscriptionFilter};
use postgres_testing::TestDatabase;
use serde::Deserialize;
use serde::de::{Deserializer, MapAccess, Visitor};
use serde_json::Value;
use serde_json::value::RawValue;
use sqlserver_testing::TestDatabases;
use sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions};
use sqlx::{AssertSqlSafe, Row as _};
use tokio::task::JoinError;
use tower::ServiceExt as _;
use uuid::Uuid;

const SPEC: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../../specs/api/exchanges.json"
));

/// Every table the SQL Server migrations make for a host to write.
const EVENT_STORE_TABLES: [&str; 8] = [
    "events",
    "outbox",
    "outbox_quarantine",
    "command_idempotency",
    "command_intents",
    "delayed_commands",
    "delayed_commands_quarantine",
    "snapshots",
];

const JSON_CONTENT_TYPE: &str = "application/json; charset=utf-8";

#[tokio::test(flavor = "multi_thread")]
async fn the_api_answers_every_exchange_in_the_spec() {
    let database = TestDatabase::start()
        .await
        .expect("PostgreSQL should start");
    let replayed = tokio::spawn(replay(database.url().to_owned(), On::Postgres)).await;
    database.stop().await.expect("PostgreSQL should stop");
    assert_every_exchange_answered(replayed, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_api_answers_every_exchange_in_the_spec_on_sql_server() {
    let databases = TestDatabases::start()
        .await
        .expect("the databases should start");
    let replayed = tokio::spawn(replay(
        databases.postgres().url().to_owned(),
        On::SqlServer(databases.sqlserver().clone()),
    ))
    .await;
    databases.stop().await.expect("the databases should stop");
    assert_every_exchange_answered(replayed, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_api_answers_every_exchange_in_the_spec_on_kurrentdb() {
    let database = TestDatabase::start()
        .await
        .expect("PostgreSQL should start");
    let replayed = tokio::spawn(replay(database.url().to_owned(), On::Kurrent)).await;
    database.stop().await.expect("PostgreSQL should stop");
    // Six ask for a stream whose versions skip one or start below one, and one checks what such a
    // stream holds.
    assert_every_exchange_answered(replayed, 7);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_api_answers_every_exchange_in_the_spec_on_dynamodb() {
    let databases = dynamodb_testing::TestDatabases::start()
        .await
        .expect("the databases should start");
    let replayed = tokio::spawn(replay(
        databases.postgres().url().to_owned(),
        On::DynamoDb(databases.dynamodb().service_url().to_owned()),
    ))
    .await;
    databases.stop().await.expect("the databases should stop");
    assert_every_exchange_answered(replayed, 0);
}

/// `impossible` counts the exchanges that ask for a stream the store cannot hold.
fn assert_every_exchange_answered(replayed: Result<Report, JoinError>, impossible: usize) {
    let report = match replayed {
        Ok(report) => report,
        Err(failure) if failure.is_panic() => std::panic::resume_unwind(failure.into_panic()),
        Err(failure) => panic!("{failure}"),
    };
    let expected_checks = spec()
        .scenarios
        .iter()
        .map(|scenario| scenario.exchanges.len() + usize::from(scenario.events.is_some()))
        .sum::<usize>();

    assert!(
        report.failures.is_empty(),
        "{} of {} checks failed:\n\n{}",
        report.failures.len(),
        report.checks,
        report.failures.join("\n\n")
    );
    assert_eq!(
        (report.checks, report.impossible),
        (expected_checks - impossible, impossible),
        "every exchange is judged"
    );
}

/// Where a replay keeps the events.
enum On {
    Postgres,
    /// Emptied before each scenario.
    SqlServer(SqlServerPool),
    /// In a node of its own for each scenario that reads or writes an event, since a node's log
    /// cannot be emptied.
    Kurrent,
    /// In a table of its own for each scenario, at this service URL.
    DynamoDb(String),
}

/// Replays every scenario on a PostgreSQL database of its own, with the events where `on` says.
async fn replay(url: String, on: On) -> Report {
    let spec = spec();
    let server = PgConnectOptions::from_str(&url).unwrap();
    let admin = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(server.clone())
        .await
        .unwrap();
    let key = SigningKey::from_secret(Some(&spec.defaults.signing_secret)).unwrap();
    let mut report = Report::default();
    // For the scenarios that read and write no event.
    let shared = match &on {
        On::Kurrent => Some(KurrentNode::start().await.unwrap()),
        On::Postgres | On::SqlServer(_) | On::DynamoDb(_) => None,
    };
    for (index, scenario) in spec.scenarios.iter().enumerate() {
        let database = format!("exchange_{}", index + 1);
        sqlx::raw_sql(AssertSqlSafe(format!("CREATE DATABASE {database}")))
            .execute(&admin)
            .await
            .unwrap();
        let pool = PgPoolOptions::new()
            .max_connections(32)
            .connect_with(server.clone().database(&database))
            .await
            .unwrap();
        migrate(&pool).await.unwrap();
        seed(&pool, &scenario.given).await;
        let mut own = None;
        let (app, log) = match &on {
            On::Postgres => (
                router(Api::new(
                    Commerce::new(PostgresAdapters::new(pool.clone(), SystemClock)),
                    key.clone(),
                )),
                EventLog::Postgres(pool.clone()),
            ),
            On::SqlServer(events) => {
                empty(events).await;
                let adapters = SqlServerAdapters::new(events.clone(), pool.clone(), SystemClock);
                (
                    router(Api::new(Commerce::new(adapters), key.clone())),
                    EventLog::SqlServer(events.clone()),
                )
            }
            On::Kurrent => {
                if scenario.needs_a_log() {
                    own = Some(KurrentNode::start().await.unwrap());
                }
                let node = own.as_ref().or(shared.as_ref()).unwrap();
                let settings = KurrentSettings::parse(node.connection_string()).unwrap();
                let store = KurrentEventStore::new(KurrentConnection::new(settings).unwrap());
                let adapters = SeparateLogAdapters::new(store, pool.clone(), SystemClock);
                let client = node.connection_string().parse().unwrap();
                (
                    router(Api::new(Commerce::new(adapters), key.clone())),
                    EventLog::Kurrent(Box::new(kurrentdb::Client::new(client).unwrap())),
                )
            }
            On::DynamoDb(service_url) => {
                let settings = DynamoDbSettings::new(service_url, Some(&database)).unwrap();
                let connection =
                    DynamoDbConnection::with_key(settings, CREDENTIAL, CREDENTIAL).await;
                // The API never reads the table's stream, and LocalStack is slow to write to a
                // table that has one.
                let table = Table::at(service_url, &database);
                table.make_without_a_stream().await;
                provision(&connection).await.unwrap();
                let store = DynamoDbEventStore::new(connection);
                let adapters = SeparateLogAdapters::new(store, pool.clone(), SystemClock);
                (
                    router(Api::new(Commerce::new(adapters), key.clone())),
                    EventLog::DynamoDb(table),
                )
            }
        };
        log.seed(&scenario.given).await;

        let impossible = match &on {
            On::Kurrent => scenario.given.streams_no_append_makes(),
            On::Postgres | On::SqlServer(_) | On::DynamoDb(_) => Vec::new(),
        };

        for (step, exchange) in scenario.exchanges.iter().enumerate() {
            if exchange.request.names_any(&impossible) {
                report.impossible += 1;
                continue;
            }
            let answer = send(&app, &exchange.request, &key).await;
            report.judge(
                format!("{} [{}]", scenario.name, step + 1),
                exchange.response.mismatch(&answer),
                &answer,
            );
        }
        // Nor does a store that cannot hold what was given hold it afterwards.
        if scenario.events.is_some() && !impossible.is_empty() {
            report.impossible += 1;
        } else if let Some(expected) = &scenario.events {
            let stored = log.stored().await;
            report.judge(
                format!("{} [events]", scenario.name),
                (stored != *expected).then(|| format!("expected {expected:?}")),
                &format!("{stored:?}"),
            );
        }
        pool.close().await;
        if let Some(node) = own {
            node.stop().await.unwrap();
        }
    }
    if let Some(node) = shared {
        node.stop().await.unwrap();
    }
    admin.close().await;
    report
}

/// Empties the event store, and starts its positions again, as a database just migrated has it.
/// SQL Server takes four seconds to make a database, so the scenarios share one.
async fn empty(pool: &SqlServerPool) {
    let mut session = pool.acquire().await.unwrap();
    for table in EVENT_STORE_TABLES {
        let emptied = session
            .client()
            .simple_query(format!("TRUNCATE TABLE event_store.{table}"))
            .await
            .unwrap();
        emptied.into_results().await.unwrap();
    }
    session.release();
}

fn spec() -> Spec {
    serde_json::from_str(SPEC).unwrap()
}

// ---------------------------------------------------------------------------------------------
// The spec
// ---------------------------------------------------------------------------------------------

#[derive(Deserialize)]
struct Spec {
    defaults: Defaults,
    scenarios: Vec<Scenario>,
}

#[derive(Deserialize)]
struct Defaults {
    signing_secret: String,
}

#[derive(Deserialize)]
struct Scenario {
    name: String,
    #[serde(default)]
    given: Given,
    exchanges: Vec<Exchange>,
    events: Option<Vec<StoredEvent>>,
}

#[derive(Default, Deserialize)]
struct Given {
    #[serde(default)]
    roles: Vec<(Uuid, String)>,
    #[serde(default)]
    order_list: Vec<OrderListSeed>,
    #[serde(default)]
    inventory_dashboard: Vec<InventoryDashboardSeed>,
    #[serde(default)]
    customer_summary: Vec<CustomerSummarySeed>,
    #[serde(default)]
    order_throughput: Vec<OrderThroughputSeed>,
    #[serde(default)]
    order_detail: Vec<OrderDetailSeed>,
    #[serde(default)]
    order_detail_lines: Vec<OrderDetailLineSeed>,
    #[serde(default)]
    order_detail_timeline: Vec<OrderDetailTimelineSeed>,
    #[serde(default)]
    events: Vec<EventSeed>,
}

impl Given {
    /// Each stream's rows with the version each starts at: the one it names, or the one after the
    /// row before it.
    fn versions(&self) -> BTreeMap<&str, Vec<(i32, &EventSeed)>> {
        let mut streams = BTreeMap::<&str, Vec<(i32, &EventSeed)>>::new();
        for row in &self.events {
            let rows = streams.entry(row.stream_id.as_str()).or_default();
            let last = rows.last().map_or(0, |(from, last)| from + last.times - 1);
            rows.push((row.stream_version.unwrap_or(last + 1), row));
        }
        streams
    }

    /// The streams whose versions do not run from one without a gap. A relational store can be made
    /// to hold them, and one that counts a stream's events itself cannot.
    fn streams_no_append_makes(&self) -> Vec<&str> {
        self.versions()
            .into_iter()
            .filter(|(_, rows)| {
                let mut rows = rows.clone();
                rows.sort_by_key(|(version, _)| *version);
                let mut next = 1;
                !rows.iter().all(|(version, row)| {
                    let follows = *version == next;
                    next = version + row.times;
                    follows
                })
            })
            .map(|(stream, _)| stream)
            .collect()
    }
}

impl Scenario {
    /// Whether any of its exchanges reads or writes an event.
    fn needs_a_log(&self) -> bool {
        !self.given.events.is_empty()
            || self.events.is_some()
            || self
                .exchanges
                .iter()
                .any(|exchange| exchange.request.path == "/commands")
    }
}

impl ExchangeRequest {
    /// Whether the body names the aggregate of any of these streams.
    fn names_any(&self, streams: &[&str]) -> bool {
        let Some(body) = &self.body else {
            return false;
        };
        let body = body.get().replace('-', "");
        streams.iter().any(|stream| {
            let (_, id) = stream.rsplit_once(':').unwrap();
            body.contains(id)
        })
    }
}

#[derive(Deserialize)]
struct OrderListSeed {
    order_id: Uuid,
    customer_id: Uuid,
    status: String,
    total_amount: String,
    total_currency: String,
    placed_utc: String,
    last_updated_utc: String,
    is_returned: bool,
    returned_utc: Option<String>,
}

#[derive(Deserialize)]
struct InventoryDashboardSeed {
    tenant_id: Uuid,
    inventory_id: Uuid,
    sku: String,
    on_hand_quantity: i32,
    reserved_quantity: i32,
    last_updated_utc: String,
}

#[derive(Deserialize)]
struct CustomerSummarySeed {
    tenant_id: Uuid,
    customer_id: Uuid,
    order_count: i32,
    lifetime_value_amount: String,
    lifetime_value_currency: String,
    last_order_utc: String,
    last_updated_utc: String,
}

#[derive(Deserialize)]
struct OrderThroughputSeed {
    tenant_id: Uuid,
    second_utc: String,
    count: i64,
}

/// A header row, every column written out, null where the order has not reached it.
#[derive(Deserialize)]
struct OrderDetailSeed {
    tenant_id: Uuid,
    order_id: Uuid,
    customer_id: Uuid,
    status: String,
    placed_utc: Option<String>,
    shipped_utc: Option<String>,
    cancelled_utc: Option<String>,
    completed_utc: Option<String>,
    returned_utc: Option<String>,
    total_amount: Option<String>,
    total_currency: Option<String>,
    shipping_address_street: Option<String>,
    shipping_address_city: Option<String>,
    shipping_address_postal_code: Option<String>,
    shipping_address_country: Option<String>,
    last_updated_utc: String,
}

#[derive(Deserialize)]
struct OrderDetailLineSeed {
    tenant_id: Uuid,
    order_id: Uuid,
    line_id: Uuid,
    sku: String,
    quantity: i32,
    unit_price_amount: String,
    unit_price_currency: String,
}

/// A timeline entry. The payload is JSON text, which the seed casts to JSONB, so the entry is
/// read back as PostgreSQL prints it, not as it was written.
#[derive(Deserialize)]
struct OrderDetailTimelineSeed {
    tenant_id: Uuid,
    order_id: Uuid,
    global_position: i64,
    event_type: String,
    occurred_utc: String,
    payload: String,
}

/// A row written straight into the event log, past every check an append makes, so a scenario
/// can hold a log no append would have written. The payload and the metadata are JSON the seed
/// casts to JSONB. A row with no version takes the one after the last row seeded for its stream,
/// and `times` writes it that many times over, each copy at the next version under an event id
/// of its own.
#[derive(Deserialize)]
struct EventSeed {
    stream_id: String,
    stream_version: Option<i32>,
    event_type: String,
    event_version: i16,
    payload: Box<RawValue>,
    metadata: Box<RawValue>,
    occurred_utc: String,
    #[serde(default = "one_copy")]
    times: i32,
}

const fn one_copy() -> i32 {
    1
}

#[derive(Deserialize)]
struct Exchange {
    request: ExchangeRequest,
    response: ExpectedResponse,
}

#[derive(Deserialize)]
struct ExchangeRequest {
    method: String,
    path: String,
    identity: Option<String>,
    /// Left out: the identity signed with the spec's secret. Null: no signature header.
    #[serde(default, deserialize_with = "present")]
    signature: Option<Option<String>>,
    #[serde(default)]
    headers: BTreeMap<String, String>,
    #[serde(default, deserialize_with = "present")]
    body: Option<Box<RawValue>>,
    body_text: Option<String>,
    /// Left out: JSON in UTF-8 for a request with a body. Null: no Content-Type header.
    #[serde(default, deserialize_with = "present")]
    content_type: Option<Option<String>>,
}

#[derive(Deserialize)]
struct ExpectedResponse {
    status: u16,
    #[serde(default, deserialize_with = "present")]
    body: Option<Box<RawValue>>,
}

#[derive(Debug, Deserialize, PartialEq)]
struct StoredEvent {
    event_type: String,
    actor_id: Option<String>,
    source: Option<String>,
    idempotency_key: Option<String>,
}

/// A member that is present, null included, is `Some`; one left out takes the default, `None`.
fn present<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(deserializer).map(Some)
}

// ---------------------------------------------------------------------------------------------
// Running an exchange
// ---------------------------------------------------------------------------------------------

/// The read-model rows a scenario starts from, written straight into the tables the API reads, as
/// the C# replay seeds them.
async fn seed(pool: &PgPool, given: &Given) {
    for (user_id, role) in &given.roles {
        sqlx::query("INSERT INTO read_models.current_user_roles (user_id, role) VALUES ($1, $2)")
            .bind(user_id)
            .bind(role)
            .execute(pool)
            .await
            .unwrap();
    }
    for row in &given.order_list {
        sqlx::query(
            "INSERT INTO read_models.order_list (order_id, customer_id, status, total_amount, \
             total_currency, placed_utc, last_updated_utc, is_returned, returned_utc) \
             VALUES ($1, $2, $3, $4::numeric, $5, $6::timestamptz, $7::timestamptz, $8, \
             $9::timestamptz)",
        )
        .bind(row.order_id)
        .bind(row.customer_id)
        .bind(&row.status)
        .bind(&row.total_amount)
        .bind(&row.total_currency)
        .bind(&row.placed_utc)
        .bind(&row.last_updated_utc)
        .bind(row.is_returned)
        .bind(row.returned_utc.as_deref())
        .execute(pool)
        .await
        .unwrap();
    }
    for row in &given.inventory_dashboard {
        sqlx::query(
            "INSERT INTO read_models.inventory_dashboard (tenant_id, inventory_id, sku, \
             on_hand_quantity, reserved_quantity, last_updated_utc) \
             VALUES ($1, $2, $3, $4, $5, $6::timestamptz)",
        )
        .bind(row.tenant_id)
        .bind(row.inventory_id)
        .bind(&row.sku)
        .bind(row.on_hand_quantity)
        .bind(row.reserved_quantity)
        .bind(&row.last_updated_utc)
        .execute(pool)
        .await
        .unwrap();
    }
    for row in &given.customer_summary {
        sqlx::query(
            "INSERT INTO read_models.customer_summary (tenant_id, customer_id, order_count, \
             lifetime_value_amount, lifetime_value_currency, last_order_utc, last_updated_utc) \
             VALUES ($1, $2, $3, $4::numeric, $5, $6::timestamptz, $7::timestamptz)",
        )
        .bind(row.tenant_id)
        .bind(row.customer_id)
        .bind(row.order_count)
        .bind(&row.lifetime_value_amount)
        .bind(&row.lifetime_value_currency)
        .bind(&row.last_order_utc)
        .bind(&row.last_updated_utc)
        .execute(pool)
        .await
        .unwrap();
    }
    for row in &given.order_throughput {
        sqlx::query(
            "INSERT INTO read_models.order_throughput (tenant_id, second_utc, count) \
             VALUES ($1, $2::timestamptz, $3)",
        )
        .bind(row.tenant_id)
        .bind(&row.second_utc)
        .bind(row.count)
        .execute(pool)
        .await
        .unwrap();
    }
    seed_order_detail(pool, given).await;
}

async fn seed_order_detail(pool: &PgPool, given: &Given) {
    for row in &given.order_detail {
        sqlx::query(
            "INSERT INTO read_models.order_detail (tenant_id, order_id, customer_id, status, \
             placed_utc, shipped_utc, cancelled_utc, completed_utc, returned_utc, total_amount, \
             total_currency, shipping_address_street, shipping_address_city, \
             shipping_address_postal_code, shipping_address_country, last_updated_utc) \
             VALUES ($1, $2, $3, $4, $5::timestamptz, $6::timestamptz, $7::timestamptz, \
             $8::timestamptz, $9::timestamptz, $10::numeric, $11, $12, $13, $14, $15, \
             $16::timestamptz)",
        )
        .bind(row.tenant_id)
        .bind(row.order_id)
        .bind(row.customer_id)
        .bind(&row.status)
        .bind(row.placed_utc.as_deref())
        .bind(row.shipped_utc.as_deref())
        .bind(row.cancelled_utc.as_deref())
        .bind(row.completed_utc.as_deref())
        .bind(row.returned_utc.as_deref())
        .bind(row.total_amount.as_deref())
        .bind(row.total_currency.as_deref())
        .bind(row.shipping_address_street.as_deref())
        .bind(row.shipping_address_city.as_deref())
        .bind(row.shipping_address_postal_code.as_deref())
        .bind(row.shipping_address_country.as_deref())
        .bind(&row.last_updated_utc)
        .execute(pool)
        .await
        .unwrap();
    }
    for row in &given.order_detail_lines {
        sqlx::query(
            "INSERT INTO read_models.order_detail_lines (tenant_id, order_id, line_id, sku, \
             quantity, unit_price_amount, unit_price_currency) \
             VALUES ($1, $2, $3, $4, $5, $6::numeric, $7)",
        )
        .bind(row.tenant_id)
        .bind(row.order_id)
        .bind(row.line_id)
        .bind(&row.sku)
        .bind(row.quantity)
        .bind(&row.unit_price_amount)
        .bind(&row.unit_price_currency)
        .execute(pool)
        .await
        .unwrap();
    }
    for row in &given.order_detail_timeline {
        sqlx::query(
            "INSERT INTO read_models.order_detail_timeline (tenant_id, order_id, global_position, \
             event_type, occurred_utc, payload) VALUES ($1, $2, $3, $4, $5::timestamptz, $6::jsonb)",
        )
        .bind(row.tenant_id)
        .bind(row.order_id)
        .bind(row.global_position)
        .bind(&row.event_type)
        .bind(&row.occurred_utc)
        .bind(&row.payload)
        .execute(pool)
        .await
        .unwrap();
    }
}

/// The event log the API under test reads, for the rows a scenario starts from and the events it
/// must have stored.
enum EventLog {
    Postgres(PgPool),
    SqlServer(SqlServerPool),
    Kurrent(Box<kurrentdb::Client>),
    DynamoDb(Table),
}

impl EventLog {
    async fn seed(&self, given: &Given) {
        if let Self::Kurrent(client) = self {
            return seed_events_on_kurrentdb(client, given).await;
        }
        let mut last_versions = BTreeMap::<&str, i32>::new();
        let mut rows = Vec::new();
        for row in &given.events {
            let last = last_versions.entry(row.stream_id.as_str()).or_insert(0);
            let version = row.stream_version.unwrap_or(*last + 1);
            match self {
                Self::Postgres(pool) => seed_event(pool, row, version).await,
                Self::SqlServer(pool) => seed_event_on_sql_server(pool, row, version).await,
                Self::DynamoDb(_) => add_event_for_dynamodb(&mut rows, row, version),
                Self::Kurrent(_) => unreachable!("seeded above"),
            }
            *last = version + row.times - 1;
        }
        if let Self::DynamoDb(table) = self {
            table.put_all(rows).await;
        }
    }

    async fn stored(&self) -> Vec<StoredEvent> {
        match self {
            Self::Postgres(pool) => stored_events(pool).await,
            Self::SqlServer(pool) => stored_events_on_sql_server(pool).await,
            Self::Kurrent(client) => stored_events_on_kurrentdb(client).await,
            Self::DynamoDb(table) => stored_events_on_dynamodb(table).await,
        }
    }
}

async fn seed_event(pool: &PgPool, row: &EventSeed, version: i32) {
    sqlx::query(
        "INSERT INTO event_store.events (stream_id, stream_version, event_id, event_type, \
         event_version, payload, metadata, occurred_utc) \
         SELECT $1, $2 + copy, gen_random_uuid(), $3, $4, $5::jsonb, $6::jsonb, \
         $7::timestamptz FROM generate_series(0, $8 - 1) AS copy",
    )
    .bind(&row.stream_id)
    .bind(version)
    .bind(&row.event_type)
    .bind(row.event_version)
    .bind(row.payload.get())
    .bind(row.metadata.get())
    .bind(&row.occurred_utc)
    .bind(row.times)
    .execute(pool)
    .await
    .unwrap();
}

async fn seed_event_on_sql_server(pool: &SqlServerPool, row: &EventSeed, version: i32) {
    let mut session = pool.acquire().await.unwrap();
    session
        .client()
        .execute(
            "INSERT INTO event_store.events (stream_id, stream_version, event_id, event_type, \
             event_version, payload, metadata, occurred_utc) \
             SELECT @P1, @P2 + copy.number, NEWID(), @P3, @P4, @P5, @P6, \
             CONVERT(DATETIMEOFFSET, @P7) \
             FROM (SELECT TOP (@P8) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) - 1 AS number \
             FROM sys.all_columns) AS copy ORDER BY copy.number",
            &[
                &row.stream_id.as_str(),
                &version,
                &row.event_type.as_str(),
                &row.event_version,
                &row.payload.get(),
                &row.metadata.get(),
                &row.occurred_utc.as_str(),
                &row.times,
            ],
        )
        .await
        .unwrap();
    session.release();
}

/// Writes the given rows as records C# would write, each stream in the order of its versions, which
/// KurrentDB counts for itself. A stream whose versions it cannot count is left out.
async fn seed_events_on_kurrentdb(client: &kurrentdb::Client, given: &Given) {
    let impossible = given.streams_no_append_makes();
    let mut waiting = given.versions();
    for rows in waiting.values_mut() {
        rows.sort_by_key(|(version, _)| *version);
        rows.reverse();
    }
    for turn in &given.events {
        let stream = turn.stream_id.as_str();
        if impossible.contains(&stream) {
            continue;
        }
        let (_, row) = waiting.get_mut(stream).unwrap().pop().unwrap();
        let metadata = format!(
            r#"{{"event_version":{},"occurred_utc":"{}","metadata":{}}}"#,
            row.event_version,
            row.occurred_utc,
            row.metadata.get()
        );
        let copies: Vec<EventData> = (0..row.times)
            .map(|_| {
                EventData::json(&row.event_type, &row.payload)
                    .unwrap()
                    .id(Uuid::new_v4())
                    .metadata(metadata.clone().into())
            })
            .collect();
        client
            .append_to_stream(stream, &kurrentdb::AppendToStreamOptions::default(), copies)
            .await
            .unwrap();
    }
}

/// Adds the given row to those a table holds, as C# would have written it `times` times over: in its
/// stream, in the log, and as an id that is taken. The counter moves with it.
fn add_event_for_dynamodb(rows: &mut Vec<Item>, row: &EventSeed, version: i32) {
    let text = |value: &str| AttributeValue::S(value.to_owned());
    let number = |value: i64| AttributeValue::N(value.to_string());
    let keyed = |partition: &str, sort: i64| {
        Item::from([
            ("pk".to_owned(), text(partition)),
            ("sk".to_owned(), number(sort)),
        ])
    };
    let mut last = match rows.pop() {
        Some(counter) => counter["current"].as_n().unwrap().parse().unwrap(),
        None => 0,
    };
    let tenant = match row.stream_id.split(':').collect::<Vec<_>>()[..] {
        [_, tenant, _] => tenant.to_owned(),
        _ => Uuid::nil().simple().to_string(),
    };
    for version in version..version + row.times {
        last += 1;
        let event_id = Uuid::new_v4().to_string();
        let event = Item::from([
            ("stream_id".to_owned(), text(&row.stream_id)),
            ("version".to_owned(), number(version.into())),
            ("event_id".to_owned(), text(&event_id)),
            ("event_type".to_owned(), text(&row.event_type)),
            ("event_version".to_owned(), number(row.event_version.into())),
            ("payload".to_owned(), text(row.payload.get())),
            ("metadata".to_owned(), text(row.metadata.get())),
            ("occurred_utc".to_owned(), text(&row.occurred_utc)),
            ("position".to_owned(), number(last)),
            ("type_name".to_owned(), text(&row.event_type)),
            ("tenant".to_owned(), text(&tenant)),
        ]);
        let mut streamed = keyed(&row.stream_id, version.into());
        streamed.extend(event.clone());
        let mut logged = keyed("$log", last);
        logged.extend(event);
        logged.insert("enqueued_utc".to_owned(), number(1_773_480_000_000));
        rows.extend([streamed, logged, keyed(&format!("$eid#{event_id}"), 0)]);
    }
    let mut counter = keyed("$counter", 0);
    counter.insert("current".to_owned(), number(last));
    counter.insert("last_aggregate".to_owned(), number(last));
    rows.push(counter);
}

async fn send(app: &Router, request: &ExchangeRequest, key: &SigningKey) -> Answer {
    let mut builder = Request::builder()
        .method(request.method.as_str())
        .uri(request.path.as_str());
    if let Some(identity) = &request.identity {
        builder = builder.header("X-Forwarded-Identity", identity);
        match &request.signature {
            None => builder = builder.header("X-Forwarded-Identity-Signature", key.sign(identity)),
            Some(Some(signature)) => {
                builder = builder.header("X-Forwarded-Identity-Signature", signature);
            }
            Some(None) => {}
        }
    }
    for (name, value) in &request.headers {
        builder = builder.header(name, value);
    }
    let text = match (&request.body, &request.body_text) {
        (Some(body), _) => Some(body.get().to_owned()),
        (None, text) => text.clone(),
    };
    let body = match text {
        Some(text) => {
            let content_type = match &request.content_type {
                None => Some(JSON_CONTENT_TYPE.to_owned()),
                Some(declared) => declared.clone(),
            };
            if let Some(content_type) = content_type {
                builder = builder.header(header::CONTENT_TYPE, content_type);
            }
            Body::from(text)
        }
        None => Body::empty(),
    };
    let response = app
        .clone()
        .oneshot(builder.body(body).unwrap())
        .await
        .unwrap();
    let status = response.status().as_u16();
    let content_type = response
        .headers()
        .get(header::CONTENT_TYPE)
        .map(|value| value.to_str().unwrap().to_owned());
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap()
        .to_vec();
    Answer {
        status,
        content_type,
        body,
    }
}

async fn stored_events(pool: &PgPool) -> Vec<StoredEvent> {
    sqlx::query(
        "SELECT event_type, metadata->>'actor_id', metadata->>'source', \
         metadata->>'idempotency_key' FROM event_store.events ORDER BY global_position",
    )
    .fetch_all(pool)
    .await
    .unwrap()
    .iter()
    .map(|row| StoredEvent {
        event_type: row.get(0),
        actor_id: row.get(1),
        source: row.get(2),
        idempotency_key: row.get(3),
    })
    .collect()
}

async fn stored_events_on_sql_server(pool: &SqlServerPool) -> Vec<StoredEvent> {
    let mut session = pool.acquire().await.unwrap();
    let rows = session
        .client()
        .simple_query(
            "SELECT event_type, JSON_VALUE(metadata, '$.actor_id'), \
             JSON_VALUE(metadata, '$.source'), JSON_VALUE(metadata, '$.idempotency_key') \
             FROM event_store.events ORDER BY global_position",
        )
        .await
        .unwrap()
        .into_first_result()
        .await
        .unwrap();
    session.release();
    let text = |row: &tiberius::Row, at: usize| row.get::<&str, _>(at).map(str::to_owned);
    rows.iter()
        .map(|row| StoredEvent {
            event_type: text(row, 0).unwrap(),
            actor_id: text(row, 1),
            source: text(row, 2),
            idempotency_key: text(row, 3),
        })
        .collect()
}

async fn stored_events_on_kurrentdb(client: &kurrentdb::Client) -> Vec<StoredEvent> {
    // Every stream but the node's own.
    let options = ReadAllOptions::default()
        .position(StreamPosition::Start)
        .filter(SubscriptionFilter::on_stream_name().regex(r"^[^$]"));
    let mut read = client.read_all(&options).await.unwrap();
    let mut stored = Vec::new();
    while let Some(event) = read.next().await.unwrap() {
        let record = event.get_original_event();
        let slot: Value = serde_json::from_slice(&record.custom_metadata).unwrap();
        let text = |name: &str| slot["metadata"][name].as_str().map(str::to_owned);
        stored.push(StoredEvent {
            event_type: record.event_type.clone(),
            actor_id: text("actor_id"),
            source: text("source"),
            idempotency_key: text("idempotency_key"),
        });
    }
    stored
}

async fn stored_events_on_dynamodb(table: &Table) -> Vec<StoredEvent> {
    let mut log: Vec<(i64, StoredEvent)> = table
        .rows()
        .await
        .iter()
        .filter(|row| row["pk"].as_s().unwrap() == "$log")
        .map(|row| {
            let metadata: Value = serde_json::from_str(row["metadata"].as_s().unwrap()).unwrap();
            let text = |name: &str| metadata[name].as_str().map(str::to_owned);
            let event = StoredEvent {
                event_type: row["event_type"].as_s().unwrap().clone(),
                actor_id: text("actor_id"),
                source: text("source"),
                idempotency_key: text("idempotency_key"),
            };
            (row["sk"].as_n().unwrap().parse().unwrap(), event)
        })
        .collect();
    log.sort_by_key(|(position, _)| *position);
    log.into_iter().map(|(_, event)| event).collect()
}

// ---------------------------------------------------------------------------------------------
// Judging an answer
// ---------------------------------------------------------------------------------------------

struct Answer {
    status: u16,
    content_type: Option<String>,
    body: Vec<u8>,
}

impl fmt::Display for Answer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let body = String::from_utf8_lossy(&self.body);
        let shown: String = body.chars().take(300).collect();
        write!(
            f,
            "{} {} {shown}{}",
            self.status,
            self.content_type.as_deref().unwrap_or("(no Content-Type)"),
            if shown.len() < body.len() { "..." } else { "" }
        )
    }
}

#[derive(Default)]
struct Report {
    checks: usize,
    /// The exchanges left out, because the store cannot hold the stream they ask for.
    impossible: usize,
    failures: Vec<String>,
}

impl Report {
    fn judge(&mut self, label: String, mismatch: Option<String>, actual: &dyn fmt::Display) {
        self.checks += 1;
        if let Some(mismatch) = mismatch {
            self.failures.push(format!(
                "{label}\n  answered: {actual}\n  because:  {mismatch}"
            ));
        }
    }
}

impl ExpectedResponse {
    fn mismatch(&self, answer: &Answer) -> Option<String> {
        if answer.status != self.status {
            return Some(format!(
                "status {}, expected {}",
                answer.status, self.status
            ));
        }
        let Some(body) = &self.body else {
            if !answer.body.is_empty() {
                return Some("a body, expected none".to_owned());
            }
            return answer
                .content_type
                .as_ref()
                .map(|content_type| format!("Content-Type {content_type} with no body"));
        };
        if body.get() == r#""$any""# {
            return None;
        }
        if answer.content_type.as_deref() != Some(JSON_CONTENT_TYPE) {
            return Some(format!(
                "Content-Type {}, expected {JSON_CONTENT_TYPE}",
                answer.content_type.as_deref().unwrap_or("(none)")
            ));
        }
        let Ok(actual) = serde_json::from_slice::<Box<RawValue>>(&answer.body) else {
            return Some("a body that is not JSON".to_owned());
        };
        json_mismatch(body, &actual, "$")
    }
}

/// One JSON value with its members in order and its numbers as written.
enum Json {
    Null,
    Bool(bool),
    Number(String),
    Text(String),
    Array(Vec<Box<RawValue>>),
    Object(Vec<(String, Box<RawValue>)>),
}

fn read(value: &RawValue) -> Json {
    let text = value.get();
    match text.as_bytes().first() {
        Some(b'{') => Json::Object(serde_json::from_str::<Members>(text).unwrap().0),
        Some(b'[') => Json::Array(serde_json::from_str(text).unwrap()),
        Some(b'"') => Json::Text(serde_json::from_str(text).unwrap()),
        Some(b't') => Json::Bool(true),
        Some(b'f') => Json::Bool(false),
        Some(b'n') => Json::Null,
        _ => Json::Number(text.to_owned()),
    }
}

// Members in the same order, numbers by their text: the wire form, not only the values.
fn json_mismatch(expected: &RawValue, actual: &RawValue, path: &str) -> Option<String> {
    let differs = || {
        Some(format!(
            "{path} is {}, expected {}",
            actual.get(),
            expected.get()
        ))
    };
    match (read(expected), read(actual)) {
        (Json::Text(placeholder), _) if placeholder == "$any" => None,
        (Json::Text(placeholder), actual_value) if placeholder == "$timestamp" => {
            match actual_value {
                Json::Text(text) if is_csharp_utc(&text) => None,
                _ => Some(format!(
                    "{path} is {}, expected a UTC timestamp",
                    actual.get()
                )),
            }
        }
        (Json::Object(expected), Json::Object(actual)) => {
            let names = |members: &[(String, Box<RawValue>)]| {
                members
                    .iter()
                    .map(|(name, _)| name.as_str())
                    .collect::<Vec<_>>()
                    .join(",")
            };
            if names(&expected) != names(&actual) {
                return Some(format!(
                    "{path} has members [{}], expected [{}]",
                    names(&actual),
                    names(&expected)
                ));
            }
            expected
                .iter()
                .zip(&actual)
                .find_map(|((name, expected), (_, actual))| {
                    json_mismatch(expected, actual, &format!("{path}.{name}"))
                })
        }
        (Json::Array(expected), Json::Array(actual)) => {
            if expected.len() != actual.len() {
                return Some(format!(
                    "{path} has {} items, expected {}",
                    actual.len(),
                    expected.len()
                ));
            }
            expected
                .iter()
                .zip(&actual)
                .enumerate()
                .find_map(|(index, (expected, actual))| {
                    json_mismatch(expected, actual, &format!("{path}[{index}]"))
                })
        }
        (Json::Number(expected), Json::Number(actual)) if expected == actual => None,
        (Json::Text(expected), Json::Text(actual)) if expected == actual => None,
        (Json::Bool(expected), Json::Bool(actual)) if expected == actual => None,
        (Json::Null, Json::Null) => None,
        _ => differs(),
    }
}

/// C#'s `DateTime` in UTC as System.Text.Json writes it: seconds, then up to seven fractional
/// digits with the trailing zeros dropped, then `Z`.
fn is_csharp_utc(text: &str) -> bool {
    let bytes = text.as_bytes();
    let digits_at = |positions: &[usize]| {
        positions
            .iter()
            .all(|&at| bytes.get(at).is_some_and(u8::is_ascii_digit))
    };
    let shape = digits_at(&[0, 1, 2, 3, 5, 6, 8, 9, 11, 12, 14, 15, 17, 18])
        && bytes.get(4) == Some(&b'-')
        && bytes.get(7) == Some(&b'-')
        && bytes.get(10) == Some(&b'T')
        && bytes.get(13) == Some(&b':')
        && bytes.get(16) == Some(&b':');
    let Some(rest) = text.get(19..).filter(|_| shape) else {
        return false;
    };
    match rest.strip_suffix('Z') {
        Some("") => true,
        Some(fraction) => fraction.strip_prefix('.').is_some_and(|digits| {
            (1..=7).contains(&digits.len())
                && digits.bytes().all(|byte| byte.is_ascii_digit())
                && !digits.ends_with('0')
        }),
        None => false,
    }
}

struct Members(Vec<(String, Box<RawValue>)>);

impl<'de> Deserialize<'de> for Members {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct MembersVisitor;

        impl<'de> Visitor<'de> for MembersVisitor {
            type Value = Members;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a JSON object")
            }

            fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Members, M::Error> {
                let mut members = Vec::new();
                while let Some(member) = map.next_entry()? {
                    members.push(member);
                }
                Ok(Members(members))
            }
        }

        deserializer.deserialize_map(MembersVisitor)
    }
}

#[test]
fn the_comparison_holds_numbers_to_their_text_and_members_to_their_order() {
    let raw = |text: &str| -> Box<RawValue> { serde_json::from_str(text).unwrap() };
    assert!(json_mismatch(&raw("[1.50,{\"a\":1}]"), &raw("[1.50, {\"a\": 1}]"), "$").is_none());
    assert!(json_mismatch(&raw("1.50"), &raw("1.5"), "$").is_some());
    assert!(json_mismatch(&raw("{\"a\":1,\"b\":2}"), &raw("{\"b\":2,\"a\":1}"), "$").is_some());
    assert!(json_mismatch(&raw("[1]"), &raw("[1,2]"), "$").is_some());
    assert!(json_mismatch(&raw("\"$any\""), &raw("{\"x\":[]}"), "$").is_none());
    assert!(
        json_mismatch(
            &raw("\"$timestamp\""),
            &raw("\"2026-03-14T10:00:00.5Z\""),
            "$"
        )
        .is_none()
    );
    assert!(
        json_mismatch(
            &raw("\"$timestamp\""),
            &raw("\"2026-03-14T10:00:00.50Z\""),
            "$"
        )
        .is_some()
    );
    assert!(json_mismatch(&raw("null"), &raw("false"), "$").is_some());
}

#[test]
fn a_csharp_utc_time_has_seconds_and_at_most_seven_significant_fraction_digits() {
    for time in [
        "2026-03-14T10:00:00Z",
        "2026-03-14T10:00:00.1Z",
        "2026-03-14T10:00:00.1234567Z",
    ] {
        assert!(is_csharp_utc(time), "{time}");
    }
    for time in [
        "2026-03-14T10:00:00",
        "2026-03-14T10:00:00.Z",
        "2026-03-14T10:00:00.10Z",
        "2026-03-14T10:00:00.12345678Z",
        "2026-03-14T10:00Z",
        "2026-03-14 10:00:00Z",
        "2026-03-14T10:00:00+00:00",
    ] {
        assert!(!is_csharp_utc(time), "{time}");
    }
}
