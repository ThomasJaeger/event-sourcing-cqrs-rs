//! The commerce service on PostgreSQL 16 with the shared migrations: the SKU registry C# keeps on
//! the write side, and an order's life driven by the outbox relay and the delay queue the way a
//! worker drives them (ADR 0008). Needs Docker.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use application::{AuthorizationMode, CommandContext};
use commerce::{
    Commerce, CommerceCommand, ConflictingHistory, GetCustomerSummary, GetOrderDetail,
    GetOrderHistory, GetOrderThroughput, IncompleteHistory, OrderThroughputRow, PostgresAdapters,
    PostgresSkuRegistry, QueryContext, QueryError, ReadModels, SkuClaim, SkuRegistry,
};
use event_store_postgres::{PostgresEventStore, PostgresOutboxRelay};
use fulfillment::{
    AdjustInventory, CreateInventory, DeliverShipment, DispatchShipment, Inventory,
    InventoryCommand, InventoryCreated, InventoryEvent, ShipmentCommand,
};
use kernel::{
    Aggregate, Clock, CommandKey, DelayQueue, DueCommands, EventCodec, EventMetadata, EventStore,
    IdempotencyStore, NewEvent, RetryPolicy, ScheduledCommand, StreamId, TenantId, Timestamp,
};
use order_fulfillment::OrderFulfillment;
use postgres_testing::TestDatabase;
use process_manager::{ProcessManager, ProcessManagerRepository};
use projection::ProjectionStore;
use sales::{
    AddOrderLine, DraftOrder, Order, OrderCommand, OrderDrafted, OrderEvent, OrderPlaced,
    PlaceOrder, SetOrderShippingAddress,
};
use serde_json::Value;
use shared_kernel::{Address, Currency, Decimal, Money};
use sqlx::postgres::PgPool;
use uuid::Uuid;

const AN_HOUR: Duration = Duration::from_secs(60 * 60);
const TWO_DAYS: Duration = Duration::from_secs(2 * 24 * 60 * 60);

// ---------------------------------------------------------------------------------------------
// The SKU registry: C#'s PostgresInventorySkuRegistryTests, fact for fact
// ---------------------------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_claims_from_separate_registries_have_exactly_one_owner() {
    on_postgres(|pool| async move {
        let mut attempts = tokio::task::JoinSet::new();
        for _ in 0..8 {
            let registry = registry(&pool);
            attempts.spawn(async move {
                let inventory_id = Uuid::new_v4();
                let claim = registry
                    .claim(TenantId::DEFAULT, inventory_id, "SKU")
                    .await
                    .unwrap();
                (inventory_id, claim)
            });
        }

        let outcomes = attempts.join_all().await;

        let owners: Vec<Uuid> = outcomes
            .iter()
            .filter(|(_, claim)| *claim == SkuClaim::Claimed)
            .map(|(inventory_id, _)| *inventory_id)
            .collect();
        assert_eq!(owners.len(), 1, "{outcomes:?}");
        assert_eq!(
            registry(&pool)
                .claim(TenantId::DEFAULT, owners[0], "SKU")
                .await
                .unwrap(),
            SkuClaim::Claimed
        );
    })
    .await;
}

#[tokio::test]
async fn a_claim_survives_without_an_append_and_only_its_own_pair_claims_again() {
    on_postgres(|pool| async move {
        let tenant = TenantId::DEFAULT;
        let inventory_id = Uuid::new_v4();
        let registry = registry(&pool);

        let first = registry.claim(tenant, inventory_id, "SKU").await.unwrap();
        let again = registry.claim(tenant, inventory_id, "SKU").await.unwrap();
        let rival = registry.claim(tenant, Uuid::new_v4(), "SKU").await.unwrap();
        let other_sku = registry.claim(tenant, inventory_id, "OTHER").await.unwrap();

        assert_eq!(
            [first, again, rival, other_sku],
            [
                SkuClaim::Claimed,
                SkuClaim::Claimed,
                SkuClaim::Taken,
                SkuClaim::Taken
            ]
        );
        assert_eq!(
            claims(&pool).await,
            [(tenant.as_uuid(), "SKU".to_owned(), inventory_id)]
        );
    })
    .await;
}

#[tokio::test]
async fn history_is_claimed_before_a_new_creation_without_waiting_for_projections() {
    on_postgres(|pool| async move {
        let tenant = TenantId::new(Uuid::new_v4()).unwrap();
        let historic = Uuid::new_v4();
        created_in_history(&pool, tenant, historic, "SKU").await;
        let registry = registry(&pool);

        let rival = registry.claim(tenant, Uuid::new_v4(), "SKU").await.unwrap();
        let historic_again = registry.claim(tenant, historic, "SKU").await.unwrap();

        assert_eq!(rival, SkuClaim::Taken);
        assert_eq!(historic_again, SkuClaim::Claimed);
        assert!(registry_initialized(&pool).await);
        let projected: i64 =
            sqlx::query_scalar("SELECT count(*) FROM read_models.sku_to_inventory_id")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(projected, 0, "the registry waited for the SKU lookup");
    })
    .await;
}

#[tokio::test]
async fn conflicting_history_blocks_initialization_and_keeps_nothing() {
    on_postgres(|pool| async move {
        let tenant = TenantId::new(Uuid::new_v4()).unwrap();
        let first = Uuid::new_v4();
        let second = Uuid::new_v4();
        created_in_history(&pool, tenant, first, "DUPLICATE").await;
        created_in_history(&pool, tenant, second, "DUPLICATE").await;
        let registry = registry(&pool);

        // Every creation fails until an operator resolves the history, not only the first.
        for _ in 0..2 {
            let error = registry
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
        }
        assert!(claims(&pool).await.is_empty(), "the backfill kept a claim");
        assert!(!registry_initialized(&pool).await);
    })
    .await;
}

#[tokio::test]
async fn two_tenants_claim_the_same_pair_independently() {
    on_postgres(|pool| async move {
        let inventory_id = Uuid::new_v4();
        let other_tenant = TenantId::new(Uuid::new_v4()).unwrap();
        let registry = registry(&pool);

        let in_default = registry
            .claim(TenantId::DEFAULT, inventory_id, "SKU")
            .await
            .unwrap();
        let in_other = registry
            .claim(other_tenant, inventory_id, "SKU")
            .await
            .unwrap();

        assert_eq!(
            (in_default, in_other),
            (SkuClaim::Claimed, SkuClaim::Claimed)
        );
    })
    .await;
}

#[tokio::test]
async fn a_blank_sku_is_refused_before_the_registry_reads_anything() {
    on_postgres(|pool| async move {
        let registry = registry(&pool);

        for blank in ["", "   ", "\t\n"] {
            let refused = registry
                .claim(TenantId::DEFAULT, Uuid::new_v4(), blank)
                .await;
            assert!(refused.is_err(), "{blank:?} was claimed");
        }

        assert!(claims(&pool).await.is_empty());
        assert!(
            !registry_initialized(&pool).await,
            "a refused claim read the history"
        );
    })
    .await;
}

#[tokio::test]
async fn history_longer_than_one_read_is_claimed_to_its_end() {
    on_postgres(|pool| async move {
        let tenant = TenantId::new(Uuid::new_v4()).unwrap();
        let mut last = Uuid::nil();
        // The backfill reads the log five hundred events at a time.
        for n in 0..=500 {
            last = Uuid::new_v4();
            created_in_history(&pool, tenant, last, &format!("SKU-{n}")).await;
        }
        let registry = registry(&pool);

        let rival = registry
            .claim(tenant, Uuid::new_v4(), "SKU-500")
            .await
            .unwrap();

        assert_eq!(rival, SkuClaim::Taken);
        assert_eq!(claims(&pool).await.len(), 501);
        assert_eq!(
            registry.claim(tenant, last, "SKU-500").await.unwrap(),
            SkuClaim::Claimed
        );
    })
    .await;
}

#[tokio::test]
async fn a_registry_whose_state_row_is_missing_refuses_every_claim() {
    on_postgres(|pool| async move {
        sqlx::query("DELETE FROM write_side.inventory_sku_registry_state")
            .execute(&pool)
            .await
            .unwrap();

        let error = registry(&pool)
            .claim(TenantId::DEFAULT, Uuid::new_v4(), "SKU")
            .await
            .unwrap_err();

        assert_eq!(
            error.0.to_string(),
            "Inventory SKU registry state has not been provisioned."
        );
        assert!(claims(&pool).await.is_empty());
    })
    .await;
}

// ---------------------------------------------------------------------------------------------
// An order's life, relayed and timed out as a worker does it
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn a_placed_order_is_paid_for_reserved_shipped_and_completed_on_postgresql() {
    on_postgres(|pool| async move {
        let shop = Shop::open(pool).await;
        let placed = shop.place_order().await;

        shop.relay_everything().await;
        let shipment_id = shop.shipment_of(placed.order_id).await;
        shop.ship(shipment_id).await;

        assert_eq!(
            shop.events::<Order>(placed.order_id).await,
            [
                "OrderDrafted",
                "OrderLineAdded",
                "ShippingAddressSet",
                "OrderPlaced",
                "OrderCompleted"
            ]
        );
        assert_eq!(
            shop.events::<Inventory>(placed.inventory_id).await,
            ["InventoryCreated", "InventoryAdjusted", "InventoryReserved"]
        );
        assert_eq!(
            shop.workflow_events(placed.order_id).await,
            [
                "OrderFulfillmentStarted",
                "PaymentAuthorizationRecorded",
                "ReservationSucceeded",
                "InventoryReservationsCompleted",
                "ShipmentSchedulingRequested",
                "ShipmentDispatchRecorded",
                "ShipmentDeliveryRecorded",
                "OrderFulfillmentCompleted"
            ]
        );
        assert_eq!(
            shop.timeouts().await,
            [
                (
                    "await-payment-timeout".to_owned(),
                    Some("Payment authorized.".to_owned())
                ),
                (
                    "await-dispatch-timeout".to_owned(),
                    Some("Shipment dispatched.".to_owned())
                ),
            ]
        );
        assert_eq!(shop.listed_status(placed.order_id).await, "Completed");
        let summary = shop
            .commerce
            .get_customer_summary(
                GetCustomerSummary {
                    customer_id: shop.customer,
                },
                &shop.asking(),
            )
            .await
            .unwrap()
            .expect("the placement opens the customer's summary");
        assert_eq!(
            (
                summary.order_count,
                summary.lifetime_value.amount().to_string()
            ),
            (1, "25.0000".to_owned()),
            "two of the SKU at 12.50, read back at the column's scale"
        );
        assert_eq!(
            shop.commerce
                .get_order_throughput(GetOrderThroughput, &shop.asking())
                .await
                .unwrap(),
            [OrderThroughputRow {
                second_utc: Timestamp::parse("2026-03-14T10:00:00Z").unwrap(),
                count: 5,
            }],
            "the order's five events, all in the second the wall stands at"
        );
        let detail = shop
            .commerce
            .get_order_detail(
                GetOrderDetail {
                    order_id: placed.order_id,
                },
                &shop.asking(),
            )
            .await
            .unwrap()
            .expect("the draft opens the order's detail");
        assert_eq!(
            (detail.header.status.to_string(), detail.header.customer_id),
            ("Completed".to_owned(), shop.customer)
        );
        let prices: Vec<String> = detail
            .lines
            .iter()
            .map(|line| line.unit_price.amount().to_string())
            .collect();
        assert_eq!(prices, ["12.5000"], "the price at the column's scale");
        let entered: Vec<&str> = detail
            .timeline
            .iter()
            .map(|entry| entry.event_type.as_str())
            .collect();
        assert_eq!(
            entered,
            [
                "OrderDrafted",
                "OrderLineAdded",
                "ShippingAddressSet",
                "OrderPlaced",
                "PaymentAuthorized",
                "ShipmentScheduled",
                "ShipmentDispatched",
                "ShipmentDelivered",
                "OrderCompleted"
            ],
            "the order's events, and its payment's and shipment's through their records"
        );
        let history = shop
            .commerce
            .get_order_history(
                GetOrderHistory {
                    order_id: placed.order_id,
                },
                &shop.asking(),
            )
            .await
            .unwrap()
            .expect("the draft opens the order's history");
        let described: Vec<&str> = history
            .steps
            .iter()
            .map(|step| step.description.as_str())
            .collect();
        assert_eq!(
            described,
            [
                "Order draft created",
                "Added 2 × SKU-1",
                "Shipping address set to 1 Main St, Springfield",
                "Order placed",
                "Order completed"
            ],
            "the order's own events, and none of its payment's or shipment's"
        );
        assert_eq!(
            history.steps[4].total.amount().to_string(),
            "25.00",
            "the total at the payload's own scale, not a column's"
        );
        assert_eq!(
            history.inspection_stream_id,
            Some(StreamId::new(
                Order::STREAM_PREFIX,
                shop.tenant,
                placed.order_id
            )),
            "an administrator is sent to the tenant's stream"
        );
        assert!(
            shop.commerce
                .adapters()
                .read_models
                .payment_for(shop.tenant, placed.order_id)
                .await
                .unwrap()
                .is_some(),
            "the payment lookup missed the order"
        );

        shop.wall.advance(TWO_DAYS + AN_HOUR);
        assert_eq!(shop.run_due().await, 0, "a cancelled timeout ran");
    })
    .await;
}

// What only a broken writer or a hand at the database stores, which no append lets through.
#[tokio::test]
async fn a_history_refuses_rows_no_append_would_have_written_on_postgresql() {
    on_postgres(|pool| async move {
        let shop = Shop::open(pool).await;
        let ours = metadata(shop.tenant);
        let others = metadata(TenantId::DEFAULT);
        let refusal = |order_id| {
            let shop = &shop;
            async move {
                match shop
                    .commerce
                    .get_order_history(GetOrderHistory { order_id }, &shop.asking())
                    .await
                {
                    Err(QueryError::HistoryIncomplete { source, .. }) => source,
                    other => panic!("expected an incomplete history, got {other:?}"),
                }
            }
        };

        let gap = Uuid::new_v4();
        shop.insert_row(gap, 1, &drafted(gap, shop.customer), &ours)
            .await;
        shop.insert_row(gap, 3, &placed(gap, shop.customer), &ours)
            .await;
        assert!(matches!(
            refusal(gap).await,
            IncompleteHistory::OutOfPlace {
                version: 3,
                why: "its version does not follow the one before"
            }
        ));

        let crossed = Uuid::new_v4();
        shop.insert_row(crossed, 1, &drafted(crossed, shop.customer), &ours)
            .await;
        shop.insert_row(crossed, 2, &placed(crossed, shop.customer), &others)
            .await;
        assert!(matches!(
            refusal(crossed).await,
            IncompleteHistory::OutOfPlace {
                version: 2,
                why: "its metadata names another tenant"
            }
        ));

        let foreign_draft = Uuid::new_v4();
        shop.insert_row(
            foreign_draft,
            1,
            &drafted(foreign_draft, shop.customer),
            &others,
        )
        .await;
        assert!(matches!(
            refusal(foreign_draft).await,
            IncompleteHistory::NoDraft
        ));

        let unreadable = Uuid::new_v4();
        shop.insert_row(unreadable, 1, &drafted(unreadable, shop.customer), &ours)
            .await;
        shop.insert_row(unreadable, 2, &placed(unreadable, shop.customer), "{}")
            .await;
        assert!(matches!(
            refusal(unreadable).await,
            IncompleteHistory::Unreadable { .. }
        ));

        // The same order in the default tenant's stream is another order to this tenant.
        let elsewhere = Uuid::new_v4();
        let default_stream = StreamId::new(Order::STREAM_PREFIX, TenantId::DEFAULT, elsewhere);
        shop.insert_row_into(
            &default_stream,
            1,
            &drafted(elsewhere, shop.customer),
            &others,
        )
        .await;
        assert_eq!(
            shop.commerce
                .get_order_history(
                    GetOrderHistory {
                        order_id: elsewhere
                    },
                    &shop.asking()
                )
                .await
                .unwrap(),
            None
        );
    })
    .await;
}

// C# counts the events it applied, so its next save conflicts. Taking the last row's version for the
// head would append on a state that never saw the missing event.
#[tokio::test]
async fn nothing_is_decided_on_a_stream_that_misses_a_version_on_postgresql() {
    on_postgres(|pool| async move {
        let shop = Shop::open(pool).await;
        let order_id = shop.place_order().await.order_id;
        let order = StreamId::new(Order::STREAM_PREFIX, shop.tenant, order_id);
        let workflow = StreamId::new(OrderFulfillment::STREAM_PREFIX, shop.tenant, order_id);

        // A command, which loads the aggregate.
        let address = shop.take_row(&order, 3).await;
        let sent = shop
            .commerce
            .dispatch(
                CommerceCommand::Order(OrderCommand::PlaceOrder(PlaceOrder { order_id })),
                &shop.as_customer(),
            )
            .await;
        assert_misses(sent.unwrap_err(), &order, 3);
        shop.put_row(&address).await;

        // A reaction, which reads the order's history. The payment is authorized, and the order still
        // has a line to reserve, so a workflow that read past the gap would go on.
        shop.relay
            .relay_pending(shop.wall.now(), &shop.commerce)
            .await
            .unwrap();
        shop.take_row(&order, 3).await;
        shop.relay().await;
        let unsent = shop.unsent().await;
        let (first, why) = &unsent[0];
        assert_eq!(first, "PaymentAuthorized");
        assert!(
            why.as_ref()
                .is_some_and(|why| why.contains("holds no event at version 3")),
            "{why:?}"
        );
        assert_eq!(
            shop.workflow_events(order_id).await,
            ["OrderFulfillmentStarted", "PaymentAuthorizationRecorded"],
            "the workflow went on past the order it could not read"
        );

        // The workflow's own stream, once the order's is whole again.
        shop.put_row(&address).await;
        shop.wall.advance(AN_HOUR);
        shop.relay_everything().await;
        shop.take_row(&workflow, 2).await;
        let adapters = shop.commerce.adapters();
        let loaded = ProcessManagerRepository::new(&adapters.store, &adapters.clock)
            .load::<OrderFulfillment>(shop.tenant, order_id)
            .await;
        assert_misses(loaded.unwrap_err(), &workflow, 2);
    })
    .await;
}

#[tokio::test]
async fn delivering_every_event_again_changes_nothing_on_postgresql() {
    on_postgres(|pool| async move {
        let shop = Shop::open(pool.clone()).await;
        let placed = shop.place_order().await;
        shop.relay_everything().await;
        let shipment_id = shop.shipment_of(placed.order_id).await;
        shop.ship(shipment_id).await;
        let before = shop.everything().await;

        let unsent = sqlx::query("UPDATE event_store.outbox SET sent_utc = NULL")
            .execute(&pool)
            .await
            .unwrap()
            .rows_affected();
        shop.relay_everything().await;

        // Two inventory events, five order events, one payment, one reservation and three
        // shipment events. A workflow's own events never reach the outbox.
        assert_eq!(unsent, 12);
        assert_eq!(shop.everything().await, before);
    })
    .await;
}

#[tokio::test]
async fn a_payment_that_never_authorizes_cancels_the_order_when_its_hour_is_up_on_postgresql() {
    on_postgres(|pool| async move {
        let shop = Shop::open(pool).await;
        let placed = shop.place_order().await;
        // Another request already holds the workflow's authorization key, so every attempt to
        // authorize fails as a fault and the placement is never answered.
        shop.bind_elsewhere(placed.order_id, "authorize-payment")
            .await;

        shop.relay().await;
        let refused = shop.unsent().await;
        assert_eq!(refused.first().unwrap().0, "OrderPlaced", "{refused:?}");
        assert_eq!(shop.run_due().await, 0, "the timeout ran before its hour");

        shop.wall.advance(AN_HOUR);
        let ran = shop.run_due().await;
        // The relay offers the placement again first. The workflow it starts has finished, so
        // the second offer changes nothing and everything after it moves.
        shop.relay_everything().await;

        assert_eq!(ran, 1);
        assert_eq!(
            shop.events::<Order>(placed.order_id).await.last().unwrap(),
            "OrderCancelled"
        );
        let workflow = shop.workflow_events(placed.order_id).await;
        assert_eq!(workflow.first().unwrap(), "OrderFulfillmentStarted");
        assert_eq!(workflow.last().unwrap(), "OrderFulfillmentCompleted");
        assert_eq!(shop.listed_status(placed.order_id).await, "Cancelled");
        let dispatched: Vec<(String, bool)> = sqlx::query_as(
            "SELECT scheduled_by_step, dispatched_at_utc IS NOT NULL \
             FROM event_store.delayed_commands ORDER BY delayed_command_id",
        )
        .fetch_all(&shop.pool)
        .await
        .unwrap();
        assert_eq!(dispatched, [("await-payment-timeout".to_owned(), true)]);
    })
    .await;
}

#[tokio::test]
async fn a_timeout_read_back_from_jsonb_binds_its_key_to_the_fingerprint_csharp_computes() {
    on_postgres(|pool| async move {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../fixtures/wire/csharp/CommandFingerprints.json"
        ))
        .unwrap();
        let timeouts: Vec<&Value> = fixture
            .as_array()
            .unwrap()
            .iter()
            .filter(|entry| {
                entry["command_type"]
                    .as_str()
                    .unwrap()
                    .starts_with("Timeout")
            })
            .collect();
        assert_eq!(timeouts.len(), 2);
        let shop = Shop::open(pool).await;

        for entry in timeouts {
            let command_type = entry["command_type"].as_str().unwrap();
            let stored = entry["stored"].as_str().unwrap();
            let scheduled_by =
                StreamId::new(OrderFulfillment::STREAM_PREFIX, shop.tenant, Uuid::new_v4());
            let key = CommandKey::new(format!("{scheduled_by}:{command_type}")).unwrap();
            shop.commerce
                .adapters()
                .delays
                .schedule(&ScheduledCommand {
                    fire_at: shop.wall.now(),
                    command_type: command_type.to_owned(),
                    payload: stored.to_owned(),
                    correlation_id: Uuid::new_v4(),
                    causation_id: Uuid::new_v4(),
                    actor_id: entry["actor_id"].as_str().unwrap().parse().unwrap(),
                    service_name: "OrderFulfillment".to_owned(),
                    idempotency_key: key.clone(),
                    scheduled_by,
                    step: "await-timeout".to_owned(),
                    tenant: shop.tenant,
                })
                .await
                .unwrap();
            let held: String = sqlx::query_scalar(
                "SELECT command_payload::text FROM event_store.delayed_commands \
                 WHERE idempotency_key = $1",
            )
            .bind(key.as_str())
            .fetch_one(&shop.pool)
            .await
            .unwrap();
            assert_ne!(held, stored, "jsonb kept the text C# stored");

            assert_eq!(shop.run_due().await, 1);

            let claim = shop
                .commerce
                .adapters()
                .keys
                .claim(shop.tenant, &key, "v1:PROBE")
                .await
                .unwrap();
            assert_eq!(
                claim.fingerprint.as_deref(),
                entry["fingerprint"].as_str(),
                "{command_type} from {held}"
            );
            assert!(claim.completed, "{command_type}");
        }
    })
    .await;
}

// ---------------------------------------------------------------------------------------------
// Support
// ---------------------------------------------------------------------------------------------

/// Runs a check against a migrated PostgreSQL of its own, and removes the container whether or
/// not the check passed.
async fn on_postgres<Fut>(check: impl FnOnce(PgPool) -> Fut)
where
    Fut: Future<Output = ()> + Send + 'static,
{
    let database = TestDatabase::start()
        .await
        .expect("PostgreSQL should start");
    let outcome = tokio::spawn(check(database.pool().clone())).await;
    database.stop().await.expect("PostgreSQL should stop");
    if let Err(failure) = outcome {
        if failure.is_panic() {
            std::panic::resume_unwind(failure.into_panic());
        }
        panic!("{failure}");
    }
}

fn drafted(order_id: Uuid, customer_id: Uuid) -> OrderEvent {
    OrderEvent::OrderDrafted(OrderDrafted {
        order_id,
        customer_id,
        drafted_utc: Timestamp::parse("2026-03-14T10:00:00Z").unwrap(),
        channel: "Api".to_owned(),
    })
}

fn placed(order_id: Uuid, customer_id: Uuid) -> OrderEvent {
    OrderEvent::OrderPlaced(OrderPlaced {
        order_id,
        customer_id,
        total: Money::new(Decimal::new(1250, 2), Currency::USD),
        placed_utc: Timestamp::parse("2026-03-14T10:00:00Z").unwrap(),
    })
}

/// An event's metadata naming the tenant, as JSON text.
fn metadata(tenant: TenantId) -> String {
    serde_json::to_string(&EventMetadata {
        event_id: Uuid::new_v4(),
        correlation_id: Uuid::new_v4(),
        causation_id: Uuid::new_v4(),
        actor_id: Uuid::new_v4(),
        source: "Api".to_owned(),
        occurred_utc: Timestamp::parse("2026-03-14T10:00:00Z").unwrap(),
        tenant,
        idempotency_key: None,
        command_fingerprint: None,
    })
    .unwrap()
}

fn registry(pool: &PgPool) -> PostgresSkuRegistry {
    PostgresSkuRegistry::new(pool.clone())
}

/// An inventory created before the registry existed: in the log, and claimed by nothing.
/// The error, or one it comes from, says which version the stream misses.
fn assert_misses(error: impl std::error::Error + 'static, stream: &StreamId, version: u32) {
    let said = kernel::error_chain(&error);
    assert!(
        said.contains(&format!(
            "stream {stream} holds no event at version {version}"
        )),
        "{said}"
    );
}

async fn created_in_history(pool: &PgPool, tenant: TenantId, inventory_id: Uuid, sku: &str) {
    let at = Timestamp::parse("2026-03-14T09:00:00Z").unwrap();
    let event = InventoryEvent::InventoryCreated(InventoryCreated {
        inventory_id,
        sku: sku.to_owned(),
        created_utc: at,
    });
    let stream = StreamId::new(Inventory::STREAM_PREFIX, tenant, inventory_id);
    let event_id = Uuid::new_v4();
    PostgresEventStore::new(pool.clone())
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

async fn claims(pool: &PgPool) -> Vec<(Uuid, String, Uuid)> {
    sqlx::query_as(
        "SELECT tenant_id, sku, inventory_id FROM write_side.inventory_sku_claims \
         ORDER BY tenant_id, sku COLLATE \"C\"",
    )
    .fetch_all(pool)
    .await
    .unwrap()
}

async fn registry_initialized(pool: &PgPool) -> bool {
    sqlx::query_scalar("SELECT initialized FROM write_side.inventory_sku_registry_state")
        .fetch_one(pool)
        .await
        .unwrap()
}

/// A clock the test moves forward, so a timeout falls due when the test says.
#[derive(Clone, Debug)]
struct Wall(Arc<Mutex<Timestamp>>);

impl Wall {
    fn at(text: &str) -> Self {
        Self(Arc::new(Mutex::new(Timestamp::parse(text).unwrap())))
    }

    fn advance(&self, span: Duration) {
        let mut now = self.0.lock().unwrap();
        *now = now.plus(span).unwrap();
    }
}

impl Clock for Wall {
    fn now(&self) -> Timestamp {
        *self.0.lock().unwrap()
    }
}

/// One tenant's shop on PostgreSQL: the service, the relay a worker runs, and the clock both
/// read. Its actor is an administrator, seeded into the current-roles table as the C# API
/// fixture seeds its default actor, so every command it sends is authorized.
struct Shop {
    commerce: Commerce<PostgresAdapters<Wall>>,
    relay: PostgresOutboxRelay,
    pool: PgPool,
    wall: Wall,
    tenant: TenantId,
    customer: Uuid,
}

/// One order a customer placed, and the inventory that stocks its only SKU.
struct Placed {
    order_id: Uuid,
    inventory_id: Uuid,
}

impl Shop {
    async fn open(pool: PgPool) -> Self {
        let wall = Wall::at("2026-03-14T10:00:00Z");
        let customer = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO read_models.current_user_roles (user_id, role) VALUES ($1, 'Admin') \
             ON CONFLICT (user_id, role) DO NOTHING",
        )
        .bind(customer)
        .execute(&pool)
        .await
        .unwrap();
        Self {
            commerce: Commerce::new(PostgresAdapters::new(pool.clone(), wall.clone())),
            relay: PostgresOutboxRelay::with_retry(pool.clone(), RetryPolicy::CSHARP, || 0.5),
            pool,
            wall,
            // Never the default tenant, so nothing that drops the tenant along the way passes.
            tenant: TenantId::new(Uuid::new_v4()).unwrap(),
            customer,
        }
    }

    fn as_customer(&self) -> CommandContext {
        CommandContext {
            command_id: Uuid::new_v4(),
            correlation_id: Uuid::new_v4(),
            actor_id: self.customer,
            source: "Api".to_owned(),
            tenant: self.tenant,
            authorization: AuthorizationMode::AuthenticatedUser,
            key: None,
        }
    }

    /// The shop's actor asking a query, signed in.
    fn asking(&self) -> QueryContext {
        QueryContext {
            actor_id: self.customer,
            tenant: self.tenant,
            authorization: AuthorizationMode::AuthenticatedUser,
        }
    }

    async fn send(&self, command: CommerceCommand) {
        self.commerce
            .dispatch(command, &self.as_customer())
            .await
            .unwrap();
    }

    /// Relays until the outbox offers nothing more at the shop's clock, as a worker drains it
    /// after a wakeup. A refused event holds back the rest until its backoff passes.
    async fn relay(&self) {
        while self
            .relay
            .relay_pending(self.wall.now(), &self.commerce)
            .await
            .unwrap()
            > 0
        {}
    }

    async fn relay_everything(&self) {
        self.relay().await;
        let unsent = self.unsent().await;
        assert!(
            unsent.is_empty(),
            "the relay left events unsent: {unsent:?}"
        );
    }

    /// The events the relay has yet to mark sent, oldest first, with why the last offer failed.
    async fn unsent(&self) -> Vec<(String, Option<String>)> {
        sqlx::query_as(
            "SELECT event_type, last_error FROM event_store.outbox \
             WHERE sent_utc IS NULL ORDER BY outbox_id",
        )
        .fetch_all(&self.pool)
        .await
        .unwrap()
    }

    /// Runs whatever the delay queue holds that has fallen due by the shop's clock.
    async fn run_due(&self) -> usize {
        self.commerce
            .adapters()
            .delays
            .run_due(self.wall.now(), &self.commerce)
            .await
            .unwrap()
    }

    /// Binds a workflow step's key to another request, so every send under it fails as a fault.
    async fn bind_elsewhere(&self, order_id: Uuid, step: &str) {
        let workflow = StreamId::new(OrderFulfillment::STREAM_PREFIX, self.tenant, order_id);
        let key = CommandKey::new(format!("{workflow}:{step}")).unwrap();
        self.commerce
            .adapters()
            .keys
            .claim(self.tenant, &key, "v1:ANOTHER-REQUEST")
            .await
            .unwrap();
    }

    /// Stocks ten of a SKU, then places an order for two of it. Nothing is relayed after the
    /// placement.
    async fn place_order(&self) -> Placed {
        let inventory_id = Uuid::new_v4();
        self.send(CommerceCommand::Inventory(
            InventoryCommand::CreateInventory(CreateInventory {
                inventory_id,
                sku: "SKU-1".to_owned(),
            }),
        ))
        .await;
        self.send(CommerceCommand::Inventory(
            InventoryCommand::AdjustInventory(AdjustInventory {
                inventory_id,
                quantity_delta: 10,
                reason: "Received stock.".to_owned(),
            }),
        ))
        .await;
        self.relay_everything().await;
        let order_id = Uuid::new_v4();
        for command in [
            OrderCommand::DraftOrder(DraftOrder {
                order_id,
                customer_id: self.customer,
            }),
            OrderCommand::AddOrderLine(AddOrderLine {
                order_id,
                line_id: Uuid::new_v4(),
                sku: "SKU-1".to_owned(),
                quantity: 2,
                unit_price: Money::new(Decimal::new(1250, 2), Currency::USD),
            }),
            OrderCommand::SetOrderShippingAddress(SetOrderShippingAddress {
                order_id,
                shipping_address: Address {
                    street: "1 Main St".to_owned(),
                    city: "Springfield".to_owned(),
                    postal_code: "12345".to_owned(),
                    country: "US".to_owned(),
                },
            }),
            OrderCommand::PlaceOrder(PlaceOrder { order_id }),
        ] {
            self.send(CommerceCommand::Order(command)).await;
        }
        Placed {
            order_id,
            inventory_id,
        }
    }

    /// Writes one row of the order's stream in the shop's tenant as it is, no rule asked.
    async fn insert_row(&self, order_id: Uuid, version: i32, event: &OrderEvent, metadata: &str) {
        let stream = StreamId::new(Order::STREAM_PREFIX, self.tenant, order_id);
        self.insert_row_into(&stream, version, event, metadata)
            .await;
    }

    async fn insert_row_into(
        &self,
        stream: &StreamId,
        version: i32,
        event: &OrderEvent,
        metadata: &str,
    ) {
        sqlx::query(
            "INSERT INTO event_store.events \
                 (stream_id, stream_version, event_id, event_type, event_version, payload, \
                  metadata, occurred_utc) \
             VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7::jsonb, now())",
        )
        .bind(stream.as_str())
        .bind(version)
        .bind(Uuid::new_v4())
        .bind(event.event_type())
        .bind(i16::try_from(event.event_version()).unwrap())
        .bind(event.encode().unwrap())
        .bind(metadata)
        .execute(&self.pool)
        .await
        .unwrap();
    }

    /// Takes one row out of a stream and answers all of it, as JSON.
    async fn take_row(&self, stream: &StreamId, version: i32) -> String {
        sqlx::query_scalar(
            "DELETE FROM event_store.events WHERE stream_id = $1 AND stream_version = $2 \
             RETURNING to_jsonb(events)::text",
        )
        .bind(stream.as_str())
        .bind(version)
        .fetch_one(&self.pool)
        .await
        .unwrap()
    }

    async fn put_row(&self, row: &str) {
        sqlx::query(
            "INSERT INTO event_store.events \
                 (global_position, stream_id, stream_version, event_id, event_type, \
                  event_version, payload, metadata, occurred_utc) \
             OVERRIDING SYSTEM VALUE \
             SELECT global_position, stream_id, stream_version, event_id, event_type, \
                    event_version, payload, metadata, occurred_utc \
             FROM jsonb_populate_record(NULL::event_store.events, $1::jsonb)",
        )
        .bind(row)
        .execute(&self.pool)
        .await
        .unwrap();
    }

    async fn shipment_of(&self, order_id: Uuid) -> Uuid {
        let adapters = self.commerce.adapters();
        let processes = ProcessManagerRepository::new(&adapters.store, &adapters.clock);
        let process = processes
            .load::<OrderFulfillment>(self.tenant, order_id)
            .await
            .unwrap();
        process
            .state()
            .shipment_id()
            .expect("the workflow asked for a shipment")
    }

    async fn ship(&self, shipment_id: Uuid) {
        self.send(CommerceCommand::Shipment(
            ShipmentCommand::DispatchShipment(DispatchShipment {
                shipment_id,
                carrier_reference: "1Z999".to_owned(),
            }),
        ))
        .await;
        self.relay_everything().await;
        self.send(CommerceCommand::Shipment(ShipmentCommand::DeliverShipment(
            DeliverShipment { shipment_id },
        )))
        .await;
        self.relay_everything().await;
    }

    /// The event types an aggregate's stream holds, oldest first.
    async fn events<A: Aggregate>(&self, id: Uuid) -> Vec<String> {
        let stream = StreamId::new(A::STREAM_PREFIX, self.tenant, id);
        let recorded = self
            .commerce
            .adapters()
            .store
            .read_stream(&stream, 0)
            .await
            .unwrap();
        recorded.into_iter().map(|event| event.event_type).collect()
    }

    /// The event types the order's fulfillment workflow holds, oldest first.
    async fn workflow_events(&self, order_id: Uuid) -> Vec<String> {
        let stream = StreamId::new(OrderFulfillment::STREAM_PREFIX, self.tenant, order_id);
        let recorded = self
            .commerce
            .adapters()
            .store
            .read_process_manager_stream(&stream, 0)
            .await
            .unwrap();
        recorded.into_iter().map(|event| event.event_type).collect()
    }

    /// What the delay queue holds, by step, in the order it was scheduled, with why each was
    /// cancelled.
    async fn timeouts(&self) -> Vec<(String, Option<String>)> {
        sqlx::query_as(
            "SELECT scheduled_by_step, cancellation_reason FROM event_store.delayed_commands \
             ORDER BY delayed_command_id",
        )
        .fetch_all(&self.pool)
        .await
        .unwrap()
    }

    /// The status the order list shows for an order.
    async fn listed_status(&self, order_id: Uuid) -> String {
        let rows = self
            .commerce
            .adapters()
            .read_models
            .order_list()
            .rows()
            .await
            .unwrap();
        let listed = rows[order_list::ORDER_LIST]
            .iter()
            .find(|row| row["order_id"] == order_id.to_string())
            .unwrap_or_else(|| panic!("order {order_id} is not listed: {rows:?}"));
        listed["status"].as_str().unwrap().to_owned()
    }

    /// Everything a delivery can change: the log, the keys, the delay queue and every read
    /// model's rows and checkpoint.
    async fn everything(&self) -> Value {
        let read_models = &self.commerce.adapters().read_models;
        let text = |sql: &'static str| async move {
            sqlx::query_scalar::<_, String>(sql)
                .fetch_one(&self.pool)
                .await
                .unwrap()
        };
        serde_json::json!({
            "events": text("SELECT count(*)::text FROM event_store.events").await,
            "keys": text(
                "SELECT coalesce(jsonb_agg(k ORDER BY idempotency_key)::text, '[]') \
                 FROM event_store.command_idempotency k"
            )
            .await,
            "delayed": text(
                "SELECT coalesce(jsonb_agg(d ORDER BY delayed_command_id)::text, '[]') \
                 FROM event_store.delayed_commands d"
            )
            .await,
            "checkpoints": text(
                "SELECT coalesce(jsonb_agg(c ORDER BY projection_name)::text, '[]') \
                 FROM read_models.projection_checkpoints c"
            )
            .await,
            "order_list": format!("{:?}", read_models.order_list().rows().await.unwrap()),
            "sku_lookup": format!("{:?}", read_models.sku_lookup().rows().await.unwrap()),
            "payment_lookup": format!("{:?}", read_models.payment_lookup().rows().await.unwrap()),
            "current_roles": format!("{:?}", read_models.current_roles().rows().await.unwrap()),
            "inventory_dashboard": format!(
                "{:?}",
                read_models.inventory_dashboard().rows().await.unwrap()
            ),
            "customer_summary": format!(
                "{:?}",
                read_models.customer_summary().rows().await.unwrap()
            ),
            "order_throughput": format!(
                "{:?}",
                read_models.order_throughput().rows().await.unwrap()
            ),
            "order_detail": format!("{:?}", read_models.order_detail().rows().await.unwrap()),
        })
    }
}
