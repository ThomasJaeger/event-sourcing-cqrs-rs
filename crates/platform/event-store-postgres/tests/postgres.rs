//! The PostgreSQL adapter against a real PostgreSQL 16, the version the C# reference targets.
//!
//! One container serves the whole run. Migrations apply once to a template database, and every
//! check gets a fresh copy of it, so checks never see each other's rows. The container is removed
//! explicitly at the end, after every check has run, whether or not they passed.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use std::any::Any;
use std::future::Future;

use event_store_postgres::{MigrationError, PostgresEventStore, migrate};
use kernel::{
    Aggregate, AppendError, DecisionContext, EventCodec, EventMetadata, EventStore, NewEvent,
    StreamId, TenantId, Timestamp,
};
use sales::{Order, OrderCommand, OrderEvent, ShipOrder};
use serde_json::Value;
use sqlx::AssertSqlSafe;
use sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions};
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::{ContainerAsync, ImageExt};
use uuid::Uuid;

const IMAGE_TAG: &str = "16.6-alpine";
const TEMPLATE: &str = "migrated_template";

#[tokio::test(flavor = "multi_thread")]
async fn the_postgres_adapter_keeps_its_contract_on_postgresql_16() {
    let container = Postgres::default()
        .with_tag(IMAGE_TAG)
        .start()
        .await
        .unwrap();
    let server = Server::connect(&container).await;
    let failures = run_checks(&server).await;
    server.admin.close().await;
    container.rm().await.unwrap();
    assert!(
        failures.is_empty(),
        "{} check(s) failed:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

async fn run_checks(server: &Server) -> Vec<String> {
    let mut failures = Vec::new();
    if let Err(failure) =
        isolate(migrations_apply_once_with_the_csharp_ledger(server.clone())).await
    {
        // Every later check copies the migrated template, so none of them can run.
        return vec![format!("migrations: {failure}")];
    }
    if let Err(contract) = event_store_contract::verify(|| server.fresh_store()).await {
        failures.push(contract.to_string());
    }

    macro_rules! check {
        ($($name:ident),+ $(,)?) => {$(
            if let Err(failure) = isolate($name(server.clone())).await {
                failures.push(format!("{}: {failure}", stringify!($name)));
            }
        )+};
    }
    check!(
        an_edited_migration_refuses_to_run,
        a_back_filled_migration_refuses_to_run,
        every_appended_event_reaches_the_outbox_in_the_same_transaction,
        read_all_never_returns_process_manager_streams,
        a_rolled_back_append_leaves_a_gap_that_readers_pass,
        concurrent_appends_to_one_stream_let_exactly_one_win,
        an_order_written_in_the_csharp_wire_format_replays_and_decides,
    );
    failures
}

// ---------------------------------------------------------------------------------------------
// Migrations

async fn migrations_apply_once_with_the_csharp_ledger(server: Server) {
    let pool = server.create_database(TEMPLATE, None).await;
    let applied = migrate(&pool).await.unwrap();
    assert_eq!(applied.len(), 32);
    assert_eq!(
        applied.first().map(|m| (m.version, m.name)),
        Some((1, "initial_event_store"))
    );
    assert!(
        migrate(&pool).await.unwrap().is_empty(),
        "a second run applies nothing"
    );

    // The ledger rows are the C# runner's: version, the name after NNNN_, and the lowercase hex
    // SHA-256 of the file bytes.
    let ledger: Vec<(i32, String, String)> = sqlx::query_as(
        "SELECT version, name, checksum FROM event_store.schema_migrations ORDER BY version",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(ledger.len(), 32);
    let directory = concat!(env!("CARGO_MANIFEST_DIR"), "/../../../migrations");
    for (version, name, checksum) in &ledger {
        let file = format!("{directory}/{version:04}_{name}.sql");
        let bytes = std::fs::read(&file).unwrap_or_else(|error| panic!("{file}: {error}"));
        assert_eq!(checksum, &sha256_hex(&bytes), "{file}");
    }
    // CREATE DATABASE ... TEMPLATE refuses while anyone is connected to the template.
    pool.close().await;
}

async fn an_edited_migration_refuses_to_run(server: Server) {
    let pool = server.fresh_database().await;
    sqlx::query("UPDATE event_store.schema_migrations SET checksum = 'edited' WHERE version = 5")
        .execute(&pool)
        .await
        .unwrap();
    let result = migrate(&pool).await;
    assert!(
        matches!(result, Err(MigrationError::ChecksumMismatch { version: 5, ref stored, .. }) if stored == "edited"),
        "{result:?}"
    );
}

async fn a_back_filled_migration_refuses_to_run(server: Server) {
    let pool = server.fresh_database().await;
    sqlx::query("DELETE FROM event_store.schema_migrations WHERE version = 10")
        .execute(&pool)
        .await
        .unwrap();
    let result = migrate(&pool).await;
    assert!(
        matches!(
            result,
            Err(MigrationError::OutOfOrder {
                version: 10,
                highest_applied: 32,
                ..
            })
        ),
        "{result:?}"
    );
}

// ---------------------------------------------------------------------------------------------
// The adapter beyond the shared contract

async fn every_appended_event_reaches_the_outbox_in_the_same_transaction(server: Server) {
    let (pool, store) = server.fresh_pool_and_store().await;
    let stream = order_stream();
    let events = [
        event(&stream, 1, "{\"n\":1}"),
        event(&stream, 2, "{\"n\":2}"),
    ];
    store.append(&stream, 0, &events).await.unwrap();

    let recorded = store.read_stream(&stream, 0).await.unwrap();
    let outbox: Vec<(Uuid, String, i16, i64, String)> = sqlx::query_as(
        "SELECT event_id, event_type, event_version, global_position, payload::text \
         FROM event_store.outbox ORDER BY outbox_id",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(outbox.len(), 2);
    for ((event_id, event_type, event_version, position, payload), stored) in
        outbox.iter().zip(&recorded)
    {
        assert_eq!(*event_id, stored.event_id);
        assert_eq!(*event_type, stored.event_type);
        assert_eq!(i32::from(*event_version), i32::from(stored.event_version));
        assert_eq!(*position, stored.global_position);
        assert_eq!(
            serde_json::from_str::<Value>(payload).unwrap(),
            serde_json::from_str::<Value>(&stored.payload).unwrap()
        );
    }

    // A refused append leaves no outbox row behind.
    let late = [event(&stream, 2, "{\"n\":3}")];
    assert!(store.append(&stream, 1, &late).await.is_err());
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM event_store.outbox")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 2);
}

// Process-manager streams hold coordination state. The Rust port has no process-manager append
// path yet, so the row goes in as the C# process-manager path writes it.
async fn read_all_never_returns_process_manager_streams(server: Server) {
    let (pool, store) = server.fresh_pool_and_store().await;
    let process_manager = format!("pm-order-fulfillment:{}", Uuid::new_v4().simple());
    let metadata = serde_json::to_string(&metadata_for(Uuid::new_v4(), TenantId::DEFAULT)).unwrap();
    sqlx::query(
        "INSERT INTO event_store.events \
             (stream_id, stream_version, event_id, event_type, event_version, payload, metadata, \
              occurred_utc) \
         VALUES ($1, 1, $2, 'FulfillmentStarted', 1, '{}'::jsonb, $3::jsonb, now())",
    )
    .bind(&process_manager)
    .bind(Uuid::new_v4())
    .bind(&metadata)
    .execute(&pool)
    .await
    .unwrap();
    let stream = order_stream();
    let aggregate_event = event(&stream, 1, "{}");
    store
        .append(&stream, 0, std::slice::from_ref(&aggregate_event))
        .await
        .unwrap();

    let all = store.read_all(0, 100).await.unwrap();
    assert_eq!(
        all.iter().map(|event| event.event_id).collect::<Vec<_>>(),
        [aggregate_event.event_id]
    );
}

async fn a_rolled_back_append_leaves_a_gap_that_readers_pass(server: Server) {
    let (_, store) = server.fresh_pool_and_store().await;
    let first_stream = order_stream();
    let first = event(&first_stream, 1, "{}");
    store
        .append(&first_stream, 0, std::slice::from_ref(&first))
        .await
        .unwrap();

    // The duplicate id fails on the insert, after the identity has handed out a position.
    let second_stream = order_stream();
    let mut duplicate = event(&second_stream, 1, "{}");
    duplicate.event_id = first.event_id;
    duplicate.metadata.event_id = first.event_id;
    let result = store.append(&second_stream, 0, &[duplicate]).await;
    assert!(
        matches!(result, Err(AppendError::DuplicateEventId { .. })),
        "{result:?}"
    );

    let after = event(&second_stream, 1, "{}");
    store
        .append(&second_stream, 0, std::slice::from_ref(&after))
        .await
        .unwrap();
    let all = store.read_all(0, 100).await.unwrap();
    assert_eq!(all.len(), 2);
    assert!(
        all[1].global_position > all[0].global_position + 1,
        "the burned position is a gap"
    );
    assert_eq!(
        store.read_all(all[0].global_position, 100).await.unwrap()[0].event_id,
        after.event_id
    );
}

async fn concurrent_appends_to_one_stream_let_exactly_one_win(server: Server) {
    let (_, store) = server.fresh_pool_and_store().await;
    let stream = order_stream();
    let mut writers = Vec::new();
    for _ in 0..8 {
        let store = store.clone();
        let stream = stream.clone();
        writers.push(tokio::spawn(async move {
            let events = [event(&stream, 1, "{}"), event(&stream, 2, "{}")];
            store.append(&stream, 0, &events).await
        }));
    }
    let mut won = 0;
    for writer in writers {
        match writer.await.unwrap() {
            Ok(()) => won += 1,
            Err(AppendError::Concurrency {
                expected_version: 0,
                ..
            }) => {}
            Err(other) => panic!("a losing writer must see a concurrency conflict, got {other:?}"),
        }
    }
    assert_eq!(won, 1);
    assert_eq!(store.read_stream(&stream, 0).await.unwrap().len(), 2);
}

// Rows as the C# store writes them: payloads straight from the C# fixtures, escaping included.
// The Rust adapter reads them, the Sales codec upcasts the version-1 draft, and the rebuilt order
// decides its next command exactly as the C# order would.
async fn an_order_written_in_the_csharp_wire_format_replays_and_decides(server: Server) {
    let (pool, store) = server.fresh_pool_and_store().await;
    let order_id: Uuid = "6f2b1c1e-4b8a-4d6e-9a51-0c3f7d2e8a10".parse().unwrap();
    let stream = StreamId::new(Order::STREAM_PREFIX, TenantId::DEFAULT, order_id);
    let rows = [
        ("OrderDrafted", 1_i16, "OrderDrafted.v1.json"),
        ("OrderLineAdded", 1, "OrderLineAdded.v1.json"),
        ("ShippingAddressSet", 1, "ShippingAddressSet.v1.json"),
        ("OrderPlaced", 1, "OrderPlaced.v1.json"),
    ];
    for (version, (event_type, event_version, fixture)) in (1_i32..).zip(rows) {
        let event_id = Uuid::new_v4();
        let mut metadata: Value =
            serde_json::from_str(&read_fixture("EventMetadata.minimal.json")).unwrap();
        metadata["event_id"] = Value::String(event_id.to_string());
        sqlx::query(
            "INSERT INTO event_store.events \
                 (stream_id, stream_version, event_id, event_type, event_version, payload, \
                  metadata, occurred_utc) \
             VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7::jsonb, now())",
        )
        .bind(stream.as_str())
        .bind(version)
        .bind(event_id)
        .bind(event_type)
        .bind(event_version)
        .bind(read_fixture(fixture))
        .bind(metadata.to_string())
        .execute(&pool)
        .await
        .unwrap();
    }

    let mut order = Order::default();
    for stored in store.read_stream(&stream, 0).await.unwrap() {
        let event =
            OrderEvent::decode(&stored.event_type, stored.event_version, &stored.payload).unwrap();
        if let OrderEvent::OrderDrafted(drafted) = &event {
            assert_eq!(
                drafted.channel, "unknown",
                "the version-1 draft is upcast on read"
            );
        }
        if let OrderEvent::OrderLineAdded(added) = &event {
            assert_eq!(
                added.sku, "SKU-Ä&+<1>",
                "C#'s \\u escapes read back as the original text"
            );
        }
        order.evolve(&event).unwrap();
    }

    let context = DecisionContext {
        now: instant(),
        source: "Api".to_owned(),
    };
    let ship = OrderCommand::ShipOrder(ShipOrder {
        order_id,
        carrier: "UPS".to_owned(),
        tracking_number: "1Z999AA10123456784".to_owned(),
    });
    let decided = order.decide(&ship, &context).unwrap();
    assert!(
        matches!(decided.as_slice(), [OrderEvent::OrderShipped(_)]),
        "{decided:?}"
    );
}

// ---------------------------------------------------------------------------------------------
// Support

#[derive(Clone)]
struct Server {
    options: PgConnectOptions,
    admin: PgPool,
}

impl Server {
    async fn connect(container: &ContainerAsync<Postgres>) -> Self {
        let host = container.get_host().await.unwrap().to_string();
        let port = container.get_host_port_ipv4(5432).await.unwrap();
        let options = PgConnectOptions::new_without_pgpass()
            .host(&host)
            .port(port)
            .username("postgres")
            .password("postgres");
        let admin = PgPoolOptions::new()
            .max_connections(2)
            .connect_with(options.clone().database("postgres"))
            .await
            .unwrap();
        Self { options, admin }
    }

    async fn create_database(&self, name: &str, template: Option<&str>) -> PgPool {
        // Both names are generated here from fixed text and UUID hex, never from input.
        let sql = match template {
            Some(template) => format!("CREATE DATABASE \"{name}\" TEMPLATE \"{template}\""),
            None => format!("CREATE DATABASE \"{name}\""),
        };
        sqlx::query(AssertSqlSafe(sql))
            .execute(&self.admin)
            .await
            .unwrap();
        PgPoolOptions::new()
            .max_connections(4)
            .connect_with(self.options.clone().database(name))
            .await
            .unwrap()
    }

    async fn fresh_database(&self) -> PgPool {
        self.create_database(
            &format!("check_{}", Uuid::new_v4().simple()),
            Some(TEMPLATE),
        )
        .await
    }

    async fn fresh_pool_and_store(&self) -> (PgPool, PostgresEventStore) {
        let pool = self.fresh_database().await;
        (pool.clone(), PostgresEventStore::new(pool))
    }

    async fn fresh_store(&self) -> PostgresEventStore {
        self.fresh_pool_and_store().await.1
    }
}

// Runs a check in its own task, so its panic becomes a reported failure and the rest still run.
async fn isolate(check: impl Future<Output = ()> + Send + 'static) -> Result<(), String> {
    tokio::spawn(check).await.map_err(|error| {
        if !error.is_panic() {
            return error.to_string();
        }
        let payload: Box<dyn Any + Send> = error.into_panic();
        payload
            .downcast::<String>()
            .map(|message| *message)
            .or_else(|payload| {
                payload
                    .downcast::<&str>()
                    .map(|message| (*message).to_owned())
            })
            .unwrap_or_else(|_| "panicked".to_owned())
    })
}

fn order_stream() -> StreamId {
    StreamId::new(Order::STREAM_PREFIX, TenantId::DEFAULT, Uuid::new_v4())
}

fn instant() -> Timestamp {
    Timestamp::parse("2026-03-16T08:15:42.987654Z").unwrap()
}

fn metadata_for(event_id: Uuid, tenant: TenantId) -> EventMetadata {
    EventMetadata {
        event_id,
        correlation_id: Uuid::new_v4(),
        causation_id: Uuid::new_v4(),
        actor_id: Uuid::new_v4(),
        source: "Api".to_owned(),
        occurred_utc: instant(),
        tenant,
        idempotency_key: None,
        command_fingerprint: None,
    }
}

fn event(stream: &StreamId, version: u32, payload: &str) -> NewEvent {
    let event_id = Uuid::new_v4();
    NewEvent {
        stream_id: stream.clone(),
        stream_version: version,
        event_id,
        event_type: "OrderNoted".to_owned(),
        event_version: 1,
        payload: payload.to_owned(),
        metadata: metadata_for(event_id, stream.tenant()),
        occurred_utc: instant(),
    }
}

fn read_fixture(file: &str) -> String {
    let path = format!(
        "{}/../../../fixtures/wire/csharp/{file}",
        env!("CARGO_MANIFEST_DIR")
    );
    std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{path}: {error}"))
}

fn sha256_hex(bytes: &[u8]) -> String {
    use sha2::Digest;
    sha2::Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}
