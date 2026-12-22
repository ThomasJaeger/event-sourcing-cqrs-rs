//! The commerce service with its events on KurrentDB or DynamoDB and everything else on PostgreSQL
//! 16, as C#'s hosts split them (ADR 0015, ADR 0016): the SKU registry fills itself from a log in
//! another database, and a keyed command records its key and its order lock beside the read models.
//! The Workers host's tests drive an order's whole life on the same pairs. Needs Docker.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use std::future::Future;

use application::{AuthorizationMode, CommandContext};
use commerce::{
    Adapters, Commerce, CommerceCommand, ConflictingHistory, SeparateLogAdapters, SkuClaim,
    SkuRegistry,
};
use dynamodb_testing::CREDENTIAL;
use event_store_dynamodb::{DynamoDbConnection, DynamoDbEventStore, DynamoDbSettings, provision};
use event_store_kurrent::{KurrentConnection, KurrentEventStore, KurrentSettings};
use fulfillment::{CreateInventory, Inventory, InventoryCommand, InventoryCreated, InventoryEvent};
use kernel::{
    Aggregate, CommandKey, EventCodec, EventMetadata, EventStore, NewEvent, StreamId, StreamPrefix,
    SystemClock, TenantId, Timestamp,
};
use sales::{DraftOrder, Order, OrderCommand};
use sqlx::postgres::PgPool;
use tokio::task::JoinError;
use uuid::Uuid;

#[tokio::test(flavor = "multi_thread")]
async fn the_registry_claims_a_history_kept_on_kurrentdb_to_its_end() {
    on_kurrentdb(claims_a_history_to_its_end).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_registry_claims_a_history_kept_on_dynamodb_to_its_end() {
    on_dynamodb(claims_a_history_to_its_end).await;
}

async fn claims_a_history_to_its_end<S: EventStore + Clone + 'static>(events: S, postgres: PgPool) {
    let tenant = TenantId::new(Uuid::new_v4()).unwrap();
    let (first, last) = (Uuid::new_v4(), Uuid::new_v4());
    // The backfill reads the log five hundred events at a time, so the last is on the second page.
    created_in_history(&events, tenant, first, "SKU-FIRST").await;
    nothing_the_registry_reads(&events, 499).await;
    created_in_history(&events, tenant, last, "SKU-LAST").await;
    let adapters = SeparateLogAdapters::new(events, postgres.clone(), SystemClock);

    let rival = adapters
        .skus()
        .claim(tenant, Uuid::new_v4(), "SKU-LAST")
        .await
        .unwrap();
    let historic_again = adapters
        .skus()
        .claim(tenant, last, "SKU-LAST")
        .await
        .unwrap();

    assert_eq!(rival, SkuClaim::Taken);
    assert_eq!(historic_again, SkuClaim::Claimed);
    assert_eq!(claims(&postgres).await, 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_history_on_kurrentdb_that_conflicts_blocks_the_registry_and_keeps_nothing() {
    on_kurrentdb(a_conflict_blocks_the_registry).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_history_on_dynamodb_that_conflicts_blocks_the_registry_and_keeps_nothing() {
    on_dynamodb(a_conflict_blocks_the_registry).await;
}

async fn a_conflict_blocks_the_registry<S: EventStore + Clone + 'static>(
    events: S,
    postgres: PgPool,
) {
    let tenant = TenantId::new(Uuid::new_v4()).unwrap();
    let second = Uuid::new_v4();
    created_in_history(&events, tenant, Uuid::new_v4(), "DUPLICATE").await;
    created_in_history(&events, tenant, second, "DUPLICATE").await;
    let adapters = SeparateLogAdapters::new(events, postgres.clone(), SystemClock);

    let error = adapters
        .skus()
        .claim(tenant, Uuid::new_v4(), "NEW")
        .await
        .unwrap_err();

    let conflict = error
        .0
        .downcast_ref::<ConflictingHistory>()
        .unwrap_or_else(|| panic!("{error:?} is not the conflict"));
    assert_eq!(
        (
            conflict.tenant,
            conflict.inventory_id,
            conflict.sku.as_str()
        ),
        (tenant, second, "DUPLICATE")
    );
    assert_eq!(claims(&postgres).await, 0, "the backfill kept a claim");
}

#[tokio::test(flavor = "multi_thread")]
async fn first_claims_that_hold_every_postgresql_connection_still_fill_the_registry_from_kurrentdb()
{
    on_kurrentdb(claims_that_hold_every_connection).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn first_claims_that_hold_every_postgresql_connection_still_fill_the_registry_from_dynamodb()
{
    on_dynamodb(claims_that_hold_every_connection).await;
}

/// More claims at once than the PostgreSQL pool has connections, every one waiting for the first
/// to fill the registry. The log is read on a connection to its own database, so none starves another.
async fn claims_that_hold_every_connection<S: EventStore + Clone + 'static>(
    events: S,
    postgres: PgPool,
) {
    let tenant = TenantId::DEFAULT;
    created_in_history(&events, tenant, Uuid::new_v4(), "TAKEN").await;
    let mut attempts = tokio::task::JoinSet::new();
    for n in 0..24 {
        let adapters = SeparateLogAdapters::new(events.clone(), postgres.clone(), SystemClock);
        attempts.spawn(async move {
            let sku = if n % 2 == 0 {
                "TAKEN".to_owned()
            } else {
                format!("SKU-{n}")
            };
            adapters
                .skus()
                .claim(tenant, Uuid::new_v4(), &sku)
                .await
                .unwrap()
        });
    }

    let answers = attempts.join_all().await;

    let taken = answers.iter().filter(|&&claim| claim == SkuClaim::Taken);
    assert_eq!(taken.count(), 12);
    assert_eq!(claims(&postgres).await, 13);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_keyed_command_writes_its_events_to_kurrentdb_and_its_key_and_claim_to_postgresql() {
    on_kurrentdb(writes_to_both_databases).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_keyed_command_writes_its_events_to_dynamodb_and_its_key_and_claim_to_postgresql() {
    on_dynamodb(writes_to_both_databases).await;
}

async fn writes_to_both_databases<S: EventStore + Clone + 'static>(events: S, postgres: PgPool) {
    let commerce = Commerce::new(SeparateLogAdapters::new(
        events.clone(),
        postgres.clone(),
        SystemClock,
    ));
    let (inventory_id, order_id) = (Uuid::new_v4(), Uuid::new_v4());
    let create = CommerceCommand::Inventory(InventoryCommand::CreateInventory(CreateInventory {
        inventory_id,
        sku: "SKU-1".to_owned(),
    }));
    let draft = CommerceCommand::Order(OrderCommand::DraftOrder(DraftOrder {
        order_id,
        customer_id: Uuid::new_v4(),
    }));

    // Each is sent twice under its key, as a client that lost the answer sends it again.
    for (command, key) in [
        (create.clone(), "create-1"),
        (create, "create-1"),
        (draft.clone(), "draft-1"),
        (draft, "draft-1"),
    ] {
        commerce.dispatch(command, &operator(key)).await.unwrap();
    }

    for (stream, stored) in [
        (stream_of::<Inventory>(inventory_id), "InventoryCreated"),
        (stream_of::<Order>(order_id), "OrderDrafted"),
    ] {
        let stored_events = events.read_stream(&stream, 0).await.unwrap();
        let types: Vec<_> = stored_events
            .iter()
            .map(|event| event.event_type.as_str())
            .collect();
        assert_eq!(types, [stored]);
    }
    assert_eq!(claims(&postgres).await, 1);
    let keys: i64 = sqlx::query_scalar("SELECT count(*) FROM event_store.command_idempotency")
        .fetch_one(&postgres)
        .await
        .unwrap();
    assert_eq!(keys, 2);
    // The PostgreSQL migrations are one set, so its database has these tables too. A host with
    // its events elsewhere leaves them empty, as C#'s does.
    let written: i64 = sqlx::query_scalar(
        "SELECT (SELECT count(*) FROM event_store.events) \
              + (SELECT count(*) FROM event_store.outbox)",
    )
    .fetch_one(&postgres)
    .await
    .unwrap();
    assert_eq!(written, 0, "PostgreSQL's event store was written to");
}

// ---------------------------------------------------------------------------------------------
// Support
// ---------------------------------------------------------------------------------------------

/// Runs a check against a KurrentDB node and a PostgreSQL of its own, and removes both containers
/// whether or not the check passed.
async fn on_kurrentdb<Fut>(check: impl FnOnce(KurrentEventStore, PgPool) -> Fut)
where
    Fut: Future<Output = ()> + Send + 'static,
{
    let databases = kurrent_testing::TestDatabases::start()
        .await
        .expect("the databases should start");
    let settings = KurrentSettings::parse(databases.kurrent().connection_string()).unwrap();
    let store = KurrentEventStore::new(KurrentConnection::new(settings).unwrap());
    let outcome = tokio::spawn(check(store, databases.postgres().pool().clone())).await;
    databases.stop().await.expect("the databases should stop");
    pass_on(outcome);
}

/// [`on_kurrentdb`], on a DynamoDB table and a PostgreSQL.
async fn on_dynamodb<Fut>(check: impl FnOnce(DynamoDbEventStore, PgPool) -> Fut)
where
    Fut: Future<Output = ()> + Send + 'static,
{
    let databases = dynamodb_testing::TestDatabases::start()
        .await
        .expect("the databases should start");
    let settings = DynamoDbSettings::new(databases.dynamodb().service_url(), None).unwrap();
    let connection = DynamoDbConnection::with_key(settings, CREDENTIAL, CREDENTIAL).await;
    provision(&connection).await.unwrap();
    let store = DynamoDbEventStore::new(connection);
    let outcome = tokio::spawn(check(store, databases.postgres().pool().clone())).await;
    databases.stop().await.expect("the databases should stop");
    pass_on(outcome);
}

/// Fails the test when its check failed.
fn pass_on(outcome: Result<(), JoinError>) {
    if let Err(failure) = outcome {
        if failure.is_panic() {
            std::panic::resume_unwind(failure.into_panic());
        }
        panic!("{failure}");
    }
}

/// A trusted operator sending under `key`, whom no permission stops.
fn operator(key: &str) -> CommandContext {
    CommandContext {
        command_id: Uuid::new_v4(),
        correlation_id: Uuid::new_v4(),
        actor_id: Uuid::from_u128(7),
        source: "AdminConsole".to_owned(),
        tenant: TenantId::DEFAULT,
        authorization: AuthorizationMode::Unenforced,
        key: Some(CommandKey::new(key).unwrap()),
    }
}

fn stream_of<A: Aggregate>(id: Uuid) -> StreamId {
    StreamId::new(A::STREAM_PREFIX, TenantId::DEFAULT, id)
}

/// An inventory created before the registry existed: in the log, and claimed by nothing.
async fn created_in_history(events: &impl EventStore, tenant: TenantId, id: Uuid, sku: &str) {
    let created = InventoryEvent::InventoryCreated(InventoryCreated {
        inventory_id: id,
        sku: sku.to_owned(),
        created_utc: Timestamp::parse("2026-03-14T09:00:00Z").unwrap(),
    });
    let stream = StreamId::new(Inventory::STREAM_PREFIX, tenant, id);
    let event = NewEvent {
        event_type: created.event_type().to_owned(),
        event_version: created.event_version(),
        payload: created.encode().unwrap(),
        ..note(&stream, tenant, 1)
    };
    events.append(&stream, 0, &[event]).await.unwrap();
}

/// Stores `count` events of no kind the registry reads, thirty to an append, which every store
/// takes in one transaction.
async fn nothing_the_registry_reads(events: &impl EventStore, count: u32) {
    let tenant = TenantId::DEFAULT;
    let stream = StreamId::new(StreamPrefix::aggregate("note"), tenant, Uuid::new_v4());
    let mut stored = 0;
    while stored < count {
        let next = count.min(stored + 30);
        let batch: Vec<_> = (stored + 1..=next)
            .map(|version| note(&stream, tenant, version))
            .collect();
        events.append(&stream, stored, &batch).await.unwrap();
        stored = next;
    }
}

fn note(stream: &StreamId, tenant: TenantId, version: u32) -> NewEvent {
    let at = Timestamp::parse("2026-03-14T09:00:00Z").unwrap();
    let event_id = Uuid::new_v4();
    NewEvent {
        stream_id: stream.clone(),
        stream_version: version,
        event_id,
        event_type: "NoteTaken".to_owned(),
        event_version: 1,
        payload: "{}".to_owned(),
        metadata: EventMetadata {
            event_id,
            correlation_id: Uuid::new_v4(),
            causation_id: Uuid::new_v4(),
            actor_id: Uuid::new_v4(),
            source: "Api".to_owned(),
            occurred_utc: at,
            tenant,
            idempotency_key: None,
            command_fingerprint: None,
        },
        occurred_utc: at,
    }
}

/// How many SKUs the registry holds.
async fn claims(postgres: &PgPool) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM write_side.inventory_sku_claims")
        .fetch_one(postgres)
        .await
        .unwrap()
}
