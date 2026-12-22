//! The commerce service with its event store on SQL Server 2019 and its read side on PostgreSQL
//! 16, as C#'s hosts split them (ADR 0014): the SKU registry fills itself from a log in another
//! database, and a keyed command records its events, its key and its order lock where C# does.
//! The Workers host's tests drive an order's whole life on the same pair. Needs Docker.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use std::future::Future;

use application::{AuthorizationMode, CommandContext};
use commerce::{
    Adapters, Commerce, CommerceCommand, ConflictingHistory, SkuClaim, SkuRegistry,
    SqlServerAdapters,
};
use event_store_sqlserver::{SqlServerEventStore, SqlServerPool};
use fulfillment::{CreateInventory, Inventory, InventoryCommand, InventoryCreated, InventoryEvent};
use kernel::{
    Aggregate, CommandKey, EventCodec, EventMetadata, EventStore, NewEvent, StreamId, SystemClock,
    TenantId, Timestamp,
};
use sales::{DraftOrder, Order, OrderCommand};
use sqlserver_testing::TestDatabases;
use sqlx::postgres::PgPool;
use uuid::Uuid;

#[tokio::test(flavor = "multi_thread")]
async fn the_registry_claims_a_history_kept_on_sql_server_to_its_end() {
    on_both(|sqlserver, postgres| async move {
        let tenant = TenantId::new(Uuid::new_v4()).unwrap();
        let mut last = Uuid::nil();
        // The backfill reads the log five hundred events at a time.
        for n in 0..=500 {
            last = Uuid::new_v4();
            created_in_history(&sqlserver, tenant, last, &format!("SKU-{n}")).await;
        }
        let adapters = SqlServerAdapters::new(sqlserver, postgres.clone(), SystemClock);

        let rival = adapters
            .skus()
            .claim(tenant, Uuid::new_v4(), "SKU-500")
            .await
            .unwrap();
        let historic_again = adapters
            .skus()
            .claim(tenant, last, "SKU-500")
            .await
            .unwrap();

        assert_eq!(rival, SkuClaim::Taken);
        assert_eq!(historic_again, SkuClaim::Claimed);
        assert_eq!(claims(&postgres).await, 501);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_history_on_sql_server_that_conflicts_blocks_the_registry_and_keeps_nothing() {
    on_both(|sqlserver, postgres| async move {
        let tenant = TenantId::new(Uuid::new_v4()).unwrap();
        let second = Uuid::new_v4();
        created_in_history(&sqlserver, tenant, Uuid::new_v4(), "DUPLICATE").await;
        created_in_history(&sqlserver, tenant, second, "DUPLICATE").await;
        let adapters = SqlServerAdapters::new(sqlserver, postgres.clone(), SystemClock);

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
    })
    .await;
}

/// More claims at once than the PostgreSQL pool has connections, every one waiting for the first
/// to fill the registry. The log is read on SQL Server's own sessions, so none starves another.
#[tokio::test(flavor = "multi_thread")]
async fn first_claims_that_hold_every_postgresql_connection_still_fill_the_registry() {
    on_both(|sqlserver, postgres| async move {
        let tenant = TenantId::DEFAULT;
        created_in_history(&sqlserver, tenant, Uuid::new_v4(), "TAKEN").await;
        let mut attempts = tokio::task::JoinSet::new();
        for n in 0..24 {
            let adapters = SqlServerAdapters::new(sqlserver.clone(), postgres.clone(), SystemClock);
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
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_keyed_command_writes_its_events_and_its_key_to_sql_server_and_its_claim_to_postgresql() {
    on_both(|sqlserver, postgres| async move {
        let commerce = Commerce::new(SqlServerAdapters::new(
            sqlserver.clone(),
            postgres.clone(),
            SystemClock,
        ));
        let (inventory_id, order_id) = (Uuid::new_v4(), Uuid::new_v4());
        let create =
            CommerceCommand::Inventory(InventoryCommand::CreateInventory(CreateInventory {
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

        let store = SqlServerEventStore::new(sqlserver.clone());
        for (stream, stored) in [
            (stream_of::<Inventory>(inventory_id), "InventoryCreated"),
            (stream_of::<Order>(order_id), "OrderDrafted"),
        ] {
            let events = store.read_stream(&stream, 0).await.unwrap();
            let types: Vec<_> = events
                .iter()
                .map(|event| event.event_type.as_str())
                .collect();
            assert_eq!(types, [stored]);
        }
        assert_eq!(
            sqlserver_count(
                &sqlserver,
                "SELECT COUNT(*) FROM event_store.command_idempotency"
            )
            .await,
            2
        );
        assert_eq!(claims(&postgres).await, 1);
        // The PostgreSQL migrations are one set, so its database has these tables too. A host on
        // SQL Server leaves them empty, as C#'s does.
        let written: i64 = sqlx::query_scalar(
            "SELECT (SELECT count(*) FROM event_store.events) \
                  + (SELECT count(*) FROM event_store.outbox) \
                  + (SELECT count(*) FROM event_store.command_intents)",
        )
        .fetch_one(&postgres)
        .await
        .unwrap();
        assert_eq!(written, 0, "PostgreSQL's event store was written to");
    })
    .await;
}

// ---------------------------------------------------------------------------------------------
// Support
// ---------------------------------------------------------------------------------------------

/// Runs a check against a pair of databases of its own and removes both containers whether or not
/// the check passed.
async fn on_both<Fut>(check: impl FnOnce(SqlServerPool, PgPool) -> Fut)
where
    Fut: Future<Output = ()> + Send + 'static,
{
    let databases = TestDatabases::start()
        .await
        .expect("the databases should start");
    let outcome = tokio::spawn(check(
        databases.sqlserver().clone(),
        databases.postgres().pool().clone(),
    ))
    .await;
    databases.stop().await.expect("the databases should stop");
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
async fn created_in_history(pool: &SqlServerPool, tenant: TenantId, id: Uuid, sku: &str) {
    let at = Timestamp::parse("2026-03-14T09:00:00Z").unwrap();
    let event = InventoryEvent::InventoryCreated(InventoryCreated {
        inventory_id: id,
        sku: sku.to_owned(),
        created_utc: at,
    });
    let stream = StreamId::new(Inventory::STREAM_PREFIX, tenant, id);
    let event_id = Uuid::new_v4();
    SqlServerEventStore::new(pool.clone())
        .append(
            &stream,
            0,
            &[NewEvent {
                stream_id: stream.clone(),
                stream_version: 1,
                event_id,
                event_type: event.event_type().to_owned(),
                event_version: event.event_version(),
                payload: event.encode().unwrap(),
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
            }],
        )
        .await
        .unwrap();
}

/// How many SKUs the registry holds.
async fn claims(postgres: &PgPool) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM write_side.inventory_sku_claims")
        .fetch_one(postgres)
        .await
        .unwrap()
}

async fn sqlserver_count(pool: &SqlServerPool, sql: &'static str) -> i32 {
    let mut session = pool.acquire().await.unwrap();
    let row = session
        .client()
        .simple_query(sql)
        .await
        .unwrap()
        .into_row()
        .await
        .unwrap()
        .unwrap();
    session.release();
    row.get(0).unwrap()
}
