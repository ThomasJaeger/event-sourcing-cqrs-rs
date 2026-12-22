//! An order's whole life in memory: the customer's commands, the relay that delivers what they
//! stored, the workflows that answer, and the timeouts that fall due (ADR 0008).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use access::{AssignRole, RevokeRole, Role, UserRolesCommand};
use application::{AuthorizationMode, CommandContext, Outcome, fingerprint};
use billing::{AuthorizePayment, Payment, PaymentCommand};
use commerce::{Commerce, CommerceCommand, DeliveryError, InMemoryAdapters, OrderLock, ReadModels};
use event_store_memory::{InMemoryDelayQueue, InMemoryWorkflowLock, Standing};
use fulfillment::{
    AdjustInventory, CreateInventory, DeliverShipment, DispatchShipment, InventoryCommand,
    ReturnShipment, ShipmentCommand,
};
use kernel::{
    Aggregate, Clock, Command, CommandKey, DelayQueue, DueCommands, EventMetadata, EventStore,
    IdempotencyStore, RecordedEvent, RelayedEvent, RetryPolicy, ScheduledCommand, StreamId,
    StreamPrefix, TenantId, Timestamp, WorkflowLock,
};
use order_fulfillment::OrderFulfillment;
use process_manager::{ProcessManager, ProcessManagerRepository};
use projection::ProjectionStore;
use returns::ReturnWorkflow;
use sales::{
    AddOrderLine, CancelOrder, DraftOrder, Order, OrderCommand, PlaceOrder, SetOrderShippingAddress,
};
use shared_kernel::{Address, Currency, Decimal, Money};
use uuid::Uuid;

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

type Service = Commerce<InMemoryAdapters<Wall>>;

const AN_HOUR: Duration = Duration::from_secs(60 * 60);
const TWO_DAYS: Duration = Duration::from_secs(2 * 24 * 60 * 60);

/// How long a delivery that should be waiting for an order's lock is given to prove it is.
const STILL_WAITING: Duration = Duration::from_millis(300);

/// One tenant's shop: the service, its clock, and how far the relay has delivered. Its actor is
/// an administrator, as the C# API fixture's default actor is, so every command it sends is
/// authorized. `tests/authorization.rs` sends as the other roles.
struct Shop {
    commerce: Service,
    wall: Wall,
    tenant: TenantId,
    customer: Uuid,
    relayed: i64,
}

/// One order a customer placed, and the inventory that stocks its only SKU.
struct Placed {
    order_id: Uuid,
    inventory_id: Uuid,
}

impl Shop {
    async fn open() -> Self {
        let wall = Wall::at("2026-03-14T10:00:00Z");
        let adapters = InMemoryAdapters {
            delays: InMemoryDelayQueue::new(RetryPolicy::CSHARP, || 0.5),
            lock: InMemoryWorkflowLock::recording(),
            ..InMemoryAdapters::new(wall.clone())
        };
        let mut shop = Self {
            commerce: Commerce::new(adapters),
            wall,
            // Never the default tenant, so nothing that drops the tenant along the way passes.
            tenant: TenantId::new(Uuid::new_v4()).unwrap(),
            customer: Uuid::new_v4(),
            relayed: 0,
        };
        shop.grant(Role::Admin).await;
        shop
    }

    /// Gives the shop's actor a role as an operator gives one: unenforced, and relayed, so the
    /// current-roles read model holds it.
    async fn grant(&mut self, role: Role) {
        let operator = CommandContext {
            authorization: AuthorizationMode::Unenforced,
            ..self.as_customer()
        };
        let assign = AssignRole {
            user_id: self.customer,
            role,
        };
        self.commerce
            .dispatch(
                CommerceCommand::UserRoles(UserRolesCommand::AssignRole(assign)),
                &operator,
            )
            .await
            .unwrap();
        self.relay().await;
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

    async fn send(&self, command: CommerceCommand) -> Outcome {
        self.commerce
            .dispatch(command, &self.as_customer())
            .await
            .unwrap()
    }

    /// Delivers every stored event past the last one delivered, oldest first, until the log is
    /// quiet or a delivery fails, as the outbox relay does: nothing moves past a failed event,
    /// and the next relay offers it again first. Answers the failure.
    async fn relay_until_refused(&mut self) -> Option<DeliveryError> {
        loop {
            let batch = self
                .commerce
                .adapters()
                .store
                .read_all(self.relayed, 100)
                .await
                .unwrap();
            if batch.is_empty() {
                return None;
            }
            for event in batch {
                let position = event.global_position;
                if let Err(failure) = self.commerce.deliver(&RelayedEvent::from(event)).await {
                    return Some(failure);
                }
                self.relayed = position;
            }
        }
    }

    async fn relay(&mut self) {
        if let Some(failure) = self.relay_until_refused().await {
            panic!("a delivery failed: {failure:?}");
        }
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

    /// Runs whatever the delay queue holds that has fallen due by the shop's clock.
    async fn run_due(&self) -> usize {
        self.commerce
            .adapters()
            .delays
            .run_due(self.wall.now(), &self.commerce)
            .await
            .unwrap()
    }

    async fn stocked(&mut self, sku: &str, quantity: i32) -> Uuid {
        let inventory_id = Uuid::new_v4();
        self.send(CommerceCommand::Inventory(
            InventoryCommand::CreateInventory(CreateInventory {
                inventory_id,
                sku: sku.to_owned(),
            }),
        ))
        .await;
        self.send(CommerceCommand::Inventory(
            InventoryCommand::AdjustInventory(AdjustInventory {
                inventory_id,
                quantity_delta: quantity,
                reason: "Received stock.".to_owned(),
            }),
        ))
        .await;
        self.relay().await;
        inventory_id
    }

    /// Stocks ten of a SKU, then places an order for two of it. Nothing is relayed after the
    /// placement.
    async fn place_order(&mut self) -> Placed {
        self.place_order_against_stock(10).await
    }

    async fn place_order_against_stock(&mut self, stock: i32) -> Placed {
        let inventory_id = self.stocked("SKU-1", stock).await;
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

    async fn payment_of(&self, order_id: Uuid) -> Uuid {
        self.commerce
            .adapters()
            .read_models
            .payment_for(self.tenant, order_id)
            .await
            .unwrap()
            .expect("the payment lookup maps the order")
    }

    async fn ship(&mut self, shipment_id: Uuid) {
        self.send(CommerceCommand::Shipment(
            ShipmentCommand::DispatchShipment(DispatchShipment {
                shipment_id,
                carrier_reference: "1Z999".to_owned(),
            }),
        ))
        .await;
        self.relay().await;
        self.send(CommerceCommand::Shipment(ShipmentCommand::DeliverShipment(
            DeliverShipment { shipment_id },
        )))
        .await;
        self.relay().await;
    }

    /// The events an aggregate's stream holds, oldest first.
    async fn recorded<A: Aggregate>(&self, id: Uuid) -> Vec<RecordedEvent> {
        let stream = StreamId::new(A::STREAM_PREFIX, self.tenant, id);
        self.commerce
            .adapters()
            .store
            .read_stream(&stream, 0)
            .await
            .unwrap()
    }

    /// The event types an aggregate's stream holds, oldest first.
    async fn events<A: Aggregate>(&self, id: Uuid) -> Vec<String> {
        self.recorded::<A>(id)
            .await
            .into_iter()
            .map(|event| event.event_type)
            .collect()
    }

    /// The order's event of this type, as stored.
    async fn order_event(&self, order_id: Uuid, event_type: &str) -> RecordedEvent {
        self.recorded::<Order>(order_id)
            .await
            .into_iter()
            .find(|event| event.event_type == event_type)
            .unwrap_or_else(|| panic!("order {order_id} has no {event_type}"))
    }

    /// The stored events past the relay's position, without delivering them.
    async fn undelivered(&self) -> Vec<RecordedEvent> {
        self.commerce
            .adapters()
            .store
            .read_all(self.relayed, 100)
            .await
            .unwrap()
    }

    /// The event types a workflow's stream holds, oldest first.
    async fn workflow_events(&self, prefix: StreamPrefix, id: Uuid) -> Vec<String> {
        let stream = StreamId::new(prefix, self.tenant, id);
        let recorded = self
            .commerce
            .adapters()
            .store
            .read_process_manager_stream(&stream, 0)
            .await
            .unwrap();
        recorded.into_iter().map(|event| event.event_type).collect()
    }

    /// What the delay queue holds, by step, in the order it was scheduled.
    fn timeouts(&self) -> Vec<(String, Standing)> {
        self.commerce
            .adapters()
            .delays
            .commands()
            .unwrap()
            .into_iter()
            .map(|held| (held.command.step, held.standing))
            .collect()
    }

    /// The status the order list shows for an order.
    async fn listed_status(&self, order_id: Uuid) -> String {
        let rows = self
            .commerce
            .adapters()
            .read_models
            .order_list
            .rows()
            .await
            .unwrap();
        let listed = rows[order_list::ORDER_LIST]
            .iter()
            .find(|row| row["order_id"] == order_id.to_string())
            .unwrap_or_else(|| panic!("order {order_id} is not listed: {rows:?}"));
        listed["status"].as_str().unwrap().to_owned()
    }
}

fn cancelled(reason: &str) -> Standing {
    Standing::Cancelled {
        reason: reason.to_owned(),
    }
}

#[tokio::test]
async fn a_placed_order_is_paid_for_reserved_shipped_and_completed() {
    let mut shop = Shop::open().await;
    let placed = shop.place_order().await;

    shop.relay().await;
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
    let payment_id = shop.payment_of(placed.order_id).await;
    assert_eq!(
        shop.events::<billing::Payment>(payment_id).await,
        ["PaymentAuthorized"]
    );
    assert_eq!(
        shop.events::<fulfillment::Inventory>(placed.inventory_id)
            .await,
        ["InventoryCreated", "InventoryAdjusted", "InventoryReserved"]
    );
    assert_eq!(
        shop.events::<fulfillment::Shipment>(shipment_id).await,
        [
            "ShipmentScheduled",
            "ShipmentDispatched",
            "ShipmentDelivered"
        ]
    );
    assert_eq!(
        shop.workflow_events(OrderFulfillment::STREAM_PREFIX, placed.order_id)
            .await,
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
        shop.timeouts(),
        [
            (
                "await-payment-timeout".to_owned(),
                cancelled("Payment authorized.")
            ),
            (
                "await-dispatch-timeout".to_owned(),
                cancelled("Shipment dispatched.")
            ),
        ]
    );
    assert_eq!(shop.listed_status(placed.order_id).await, "Completed");

    shop.wall.advance(TWO_DAYS + AN_HOUR);
    assert_eq!(shop.run_due().await, 0, "a cancelled timeout ran");
}

#[tokio::test]
async fn read_models_the_relay_never_reached_catch_up_from_the_log() {
    let mut shop = Shop::open().await;
    let placed = shop.place_order().await;
    let end_of_log = shop.undelivered().await.last().unwrap().global_position;

    let caught_up = shop.commerce.catch_up_read_models().await.unwrap();
    let again = shop.commerce.catch_up_read_models().await.unwrap();

    let names: Vec<&str> = caught_up.iter().map(|(name, _)| *name).collect();
    assert_eq!(
        names,
        [
            "order-list",
            "sku-to-inventory-id",
            "order-id-to-payment-id",
            "current-roles",
            "inventory-dashboard",
            "customer-summary",
            "order-throughput",
            "order-detail"
        ]
    );
    assert!(
        caught_up
            .iter()
            .all(|(_, reached)| reached.position == end_of_log),
        "{caught_up:?}"
    );
    assert_eq!(caught_up[0].1.written, 1, "the placement lists the order");
    assert_eq!(caught_up[5].1.written, 1, "the placement opens a summary");
    assert_eq!(
        caught_up[6].1.written, 4,
        "the draft, its line, its address and the placement each count"
    );
    assert_eq!(
        caught_up[7].1.written, 4,
        "the draft, its line, its address and the placement each enter the order's timeline"
    );
    assert!(
        again.iter().all(|(_, reached)| reached.written == 0),
        "{again:?}"
    );
    assert_eq!(shop.listed_status(placed.order_id).await, "Placed");
    // The relay then finds the read models at their checkpoints, and the workflow answers.
    shop.relay().await;
    shop.payment_of(placed.order_id).await;
}

#[tokio::test]
async fn the_roles_a_user_is_given_are_read_back_once_relayed() {
    let mut shop = Shop::open().await;
    let user = Uuid::new_v4();
    for command in [
        UserRolesCommand::AssignRole(AssignRole {
            user_id: user,
            role: Role::Admin,
        }),
        UserRolesCommand::AssignRole(AssignRole {
            user_id: user,
            role: Role::Support,
        }),
        UserRolesCommand::RevokeRole(RevokeRole {
            user_id: user,
            role: Role::Admin,
        }),
    ] {
        let operator = CommandContext {
            authorization: AuthorizationMode::Unenforced,
            ..shop.as_customer()
        };
        shop.commerce
            .dispatch(CommerceCommand::UserRoles(command), &operator)
            .await
            .unwrap();
    }
    let read_models = &shop.commerce.adapters().read_models;
    let before = read_models.roles_for(user).await.unwrap();

    shop.relay().await;

    let read_models = &shop.commerce.adapters().read_models;
    let after = read_models.roles_for(user).await.unwrap();
    let nobody = read_models.roles_for(Uuid::new_v4()).await.unwrap();
    assert_eq!(
        before,
        BTreeSet::new(),
        "roles were read before the relay delivered them"
    );
    assert_eq!(after, BTreeSet::from([Role::Support]));
    assert_eq!(nobody, BTreeSet::new());
}

#[tokio::test]
async fn a_command_the_workflow_sends_carries_the_trace_of_the_event_it_answers() {
    let mut shop = Shop::open().await;
    let placed = shop.place_order().await;

    shop.relay().await;

    let placement = shop.order_event(placed.order_id, "OrderPlaced").await;
    let payment_id = shop.payment_of(placed.order_id).await;
    let authorized = &shop.recorded::<Payment>(payment_id).await[0];
    let workflow = StreamId::new(
        OrderFulfillment::STREAM_PREFIX,
        shop.tenant,
        placed.order_id,
    );
    let sent = PaymentCommand::AuthorizePayment(AuthorizePayment {
        payment_id,
        order_id: placed.order_id,
        amount: Money::new(Decimal::new(2500, 2), Currency::USD),
        payment_method_reference: "system-orchestrated".to_owned(),
    });
    let expected_fingerprint = fingerprint(
        OrderFulfillment::ACTOR.id,
        AuthorizationMode::SystemActor,
        &format!("{}.AuthorizePayment", PaymentCommand::TYPE_NAMESPACE),
        &sent.encode().unwrap(),
    )
    .unwrap();
    let metadata = &authorized.metadata;
    assert_eq!(metadata.causation_id, placement.metadata.event_id);
    assert_eq!(metadata.correlation_id, placement.metadata.correlation_id);
    assert_eq!(metadata.actor_id, OrderFulfillment::ACTOR.id);
    assert_eq!(metadata.source, OrderFulfillment::ACTOR.service_name);
    assert_eq!(metadata.tenant, shop.tenant);
    assert_eq!(
        metadata.idempotency_key.as_deref(),
        Some(format!("{workflow}:authorize-payment").as_str())
    );
    assert_eq!(
        metadata.command_fingerprint.as_deref(),
        Some(expected_fingerprint.as_str())
    );
}

#[tokio::test]
async fn a_timeout_is_scheduled_with_the_trace_of_the_event_that_started_the_workflow() {
    let mut shop = Shop::open().await;
    let placed = shop.place_order().await;

    shop.relay().await;

    let placement = shop.order_event(placed.order_id, "OrderPlaced").await;
    let workflow = StreamId::new(
        OrderFulfillment::STREAM_PREFIX,
        shop.tenant,
        placed.order_id,
    );
    let held = shop.commerce.adapters().delays.commands().unwrap();
    let scheduled = &held[0].command;
    assert_eq!(
        scheduled,
        &ScheduledCommand {
            fire_at: placement.metadata.occurred_utc.plus(AN_HOUR).unwrap(),
            command_type: "TimeoutAwaitingPaymentForOrder".to_owned(),
            payload: format!(r#"{{"order_id":"{}"}}"#, placed.order_id),
            correlation_id: placement.metadata.correlation_id,
            causation_id: placement.metadata.event_id,
            actor_id: OrderFulfillment::ACTOR.id,
            service_name: OrderFulfillment::ACTOR.service_name.to_owned(),
            idempotency_key: CommandKey::new(format!("{workflow}:await-payment-timeout")).unwrap(),
            scheduled_by: workflow.clone(),
            step: "await-payment-timeout".to_owned(),
            tenant: shop.tenant,
        }
    );
}

#[tokio::test]
async fn an_order_the_stock_cannot_cover_is_cancelled_and_its_payment_voided() {
    let mut shop = Shop::open().await;
    let placed = shop.place_order_against_stock(1).await;

    shop.relay().await;

    let payment_id = shop.payment_of(placed.order_id).await;
    assert_eq!(
        shop.events::<Order>(placed.order_id).await.last().unwrap(),
        "OrderCancelled"
    );
    assert_eq!(
        shop.events::<Payment>(payment_id).await,
        ["PaymentAuthorized", "PaymentVoided"]
    );
    assert_eq!(
        shop.events::<fulfillment::Inventory>(placed.inventory_id)
            .await,
        ["InventoryCreated", "InventoryAdjusted"],
        "nothing was reserved, so nothing is released"
    );
    assert_eq!(
        shop.workflow_events(OrderFulfillment::STREAM_PREFIX, placed.order_id)
            .await
            .last()
            .unwrap(),
        "OrderFulfillmentCompleted"
    );
    assert_eq!(
        shop.timeouts(),
        [(
            "await-payment-timeout".to_owned(),
            cancelled("Payment authorized.")
        )],
        "no shipment was asked for, so no dispatch deadline was set"
    );
}

#[tokio::test]
async fn a_placement_is_answered_under_its_orders_lock() {
    let mut shop = Shop::open().await;
    let placed = shop.place_order().await;
    let undelivered = shop.undelivered().await;
    let placement = undelivered
        .iter()
        .find(|event| event.event_type == "OrderPlaced")
        .unwrap()
        .clone();
    let lock = &shop.commerce.adapters().lock;
    let held = lock
        .hold(OrderLock::new(shop.tenant, placed.order_id).key())
        .await
        .unwrap();

    let relayed = RelayedEvent::from(placement);
    let delivery = shop.commerce.deliver(&relayed);
    tokio::pin!(delivery);
    let early = tokio::time::timeout(STILL_WAITING, delivery.as_mut()).await;
    lock.release(held).await.unwrap();
    delivery.await.unwrap();

    assert!(
        early.is_err(),
        "the placement was answered inside a held lock"
    );
    assert_eq!(
        shop.workflow_events(OrderFulfillment::STREAM_PREFIX, placed.order_id)
            .await,
        ["OrderFulfillmentStarted"],
        "the placement was answered once the lock was let go"
    );
}

#[tokio::test]
async fn a_placement_takes_its_orders_lock_once_for_everything_it_sends() {
    let mut shop = Shop::open().await;
    let placed = shop.place_order().await;
    let placement = shop
        .undelivered()
        .await
        .into_iter()
        .find(|event| event.event_type == "OrderPlaced")
        .unwrap();
    let lock = &shop.commerce.adapters().lock;
    let before = lock.taken().unwrap().len();

    shop.commerce
        .deliver(&RelayedEvent::from(placement))
        .await
        .unwrap();

    // The payment the reaction asks for is an order command, and it runs inside the lock the
    // delivery took rather than taking the key a second time.
    assert_eq!(
        lock.taken().unwrap()[before..],
        [OrderLock::new(shop.tenant, placed.order_id).key()]
    );
    assert_eq!(
        shop.undelivered().await.last().unwrap().event_type,
        "PaymentAuthorized"
    );
}

#[tokio::test]
async fn a_due_timeout_waits_for_its_orders_lock_and_takes_it_once() {
    let mut shop = Shop::open().await;
    let placed = shop.place_order().await;
    shop.bind_elsewhere(placed.order_id, "authorize-payment")
        .await;
    assert!(shop.relay_until_refused().await.is_some());
    shop.wall.advance(AN_HOUR);
    let lock = &shop.commerce.adapters().lock;
    let order = OrderLock::new(shop.tenant, placed.order_id).key();
    let held = lock.hold(order).await.unwrap();
    let before = lock.taken().unwrap().len();

    let running = shop.run_due();
    tokio::pin!(running);
    let early = tokio::time::timeout(STILL_WAITING, running.as_mut()).await;
    lock.release(held).await.unwrap();
    let ran = running.await;

    assert!(early.is_err(), "the timeout ran inside a held lock");
    assert_eq!(ran, 1);
    // The cancellation the timeout sends is an order command, and it runs inside the lock the
    // timeout took.
    assert_eq!(lock.taken().unwrap()[before..], [order]);
    assert_eq!(
        shop.events::<Order>(placed.order_id).await.last().unwrap(),
        "OrderCancelled"
    );
}

#[tokio::test]
async fn an_event_nothing_reads_is_delivered_without_being_decoded() {
    let shop = Shop::open().await;
    let event_id = Uuid::new_v4();
    let unknown = RelayedEvent {
        global_position: 1,
        event_type: "LoyaltyPointsAwarded".to_owned(),
        event_version: 3,
        // Not even a payload this build could read.
        payload: "{\"points\": \"many\"".to_owned(),
        metadata: EventMetadata {
            event_id,
            correlation_id: Uuid::new_v4(),
            causation_id: Uuid::new_v4(),
            actor_id: Uuid::new_v4(),
            source: "Loyalty".to_owned(),
            occurred_utc: shop.wall.now(),
            tenant: shop.tenant,
            idempotency_key: None,
            command_fingerprint: None,
        },
        occurred_utc: shop.wall.now(),
    };

    shop.commerce.deliver(&unknown).await.unwrap();

    assert!(shop.undelivered().await.is_empty(), "something answered it");
    assert!(shop.timeouts().is_empty());
}

#[tokio::test]
async fn a_shipment_event_is_answered_under_the_lock_of_the_order_it_ships() {
    let mut shop = Shop::open().await;
    let placed = shop.place_order().await;
    shop.relay().await;
    let shipment_id = shop.shipment_of(placed.order_id).await;
    shop.send(CommerceCommand::Shipment(
        ShipmentCommand::DispatchShipment(DispatchShipment {
            shipment_id,
            carrier_reference: "1Z999".to_owned(),
        }),
    ))
    .await;
    let dispatch = shop.undelivered().await.pop().unwrap();
    assert_eq!(dispatch.event_type, "ShipmentDispatched");
    let lock = &shop.commerce.adapters().lock;
    let held = lock
        .hold(OrderLock::new(shop.tenant, placed.order_id).key())
        .await
        .unwrap();

    let relayed = RelayedEvent::from(dispatch);
    let delivery = shop.commerce.deliver(&relayed);
    tokio::pin!(delivery);
    let early = tokio::time::timeout(STILL_WAITING, delivery.as_mut()).await;
    lock.release(held).await.unwrap();
    delivery.await.unwrap();

    assert!(
        early.is_err(),
        "the dispatch was answered inside a held lock"
    );
    assert_eq!(
        shop.workflow_events(OrderFulfillment::STREAM_PREFIX, placed.order_id)
            .await
            .last()
            .unwrap(),
        "ShipmentDispatchRecorded"
    );
}

#[tokio::test]
async fn delivering_every_event_again_changes_nothing() {
    let mut shop = Shop::open().await;
    let placed = shop.place_order().await;
    shop.relay().await;
    let shipment_id = shop.shipment_of(placed.order_id).await;
    shop.ship(shipment_id).await;
    let before = shop
        .commerce
        .adapters()
        .store
        .read_all(0, 1000)
        .await
        .unwrap()
        .len();
    let workflow_before = shop
        .workflow_events(OrderFulfillment::STREAM_PREFIX, placed.order_id)
        .await;

    shop.relayed = 0;
    shop.relay().await;

    let after = shop
        .commerce
        .adapters()
        .store
        .read_all(0, 1000)
        .await
        .unwrap()
        .len();
    assert_eq!(after, before, "a redelivery appended to an aggregate");
    assert_eq!(
        shop.workflow_events(OrderFulfillment::STREAM_PREFIX, placed.order_id)
            .await,
        workflow_before
    );
}

#[tokio::test]
async fn a_payment_that_never_authorizes_cancels_the_order_when_its_hour_is_up() {
    let mut shop = Shop::open().await;
    let placed = shop.place_order().await;
    // Another request already holds the workflow's authorization key, so every attempt to
    // authorize fails as a fault and the placement is never answered.
    shop.bind_elsewhere(placed.order_id, "authorize-payment")
        .await;

    let failure = shop.relay_until_refused().await;
    assert!(
        matches!(&failure, Some(DeliveryError::Workflow { event_type, .. }) if event_type == "OrderPlaced"),
        "{failure:?}"
    );
    assert_eq!(shop.run_due().await, 0, "the timeout ran before its hour");

    shop.wall.advance(AN_HOUR);
    let ran = shop.run_due().await;
    // The relay offers the placement again first. The workflow it starts has finished, so the
    // second offer changes nothing and everything after it moves.
    shop.relay().await;

    assert_eq!(ran, 1);
    let placement = shop.order_event(placed.order_id, "OrderPlaced").await;
    let cancellation = shop.order_event(placed.order_id, "OrderCancelled").await;
    assert_eq!(
        cancellation.metadata.causation_id, placement.metadata.event_id,
        "the timeout's reaction names the event that scheduled it"
    );
    assert_eq!(
        cancellation.metadata.correlation_id,
        placement.metadata.correlation_id
    );
    assert_eq!(
        shop.events::<Order>(placed.order_id).await.last().unwrap(),
        "OrderCancelled"
    );
    let workflow_events = shop
        .workflow_events(OrderFulfillment::STREAM_PREFIX, placed.order_id)
        .await;
    assert_eq!(workflow_events.first().unwrap(), "OrderFulfillmentStarted");
    assert_eq!(workflow_events.last().unwrap(), "OrderFulfillmentCompleted");
    assert_eq!(shop.listed_status(placed.order_id).await, "Cancelled");
}

#[tokio::test]
async fn a_shipment_that_never_leaves_cancels_the_order_and_gives_everything_back() {
    let mut shop = Shop::open().await;
    let placed = shop.place_order().await;
    shop.relay().await;
    let payment_id = shop.payment_of(placed.order_id).await;

    shop.wall.advance(TWO_DAYS);
    let ran = shop.run_due().await;
    shop.relay().await;

    assert_eq!(ran, 1, "the dispatch timeout is the one still waiting");
    assert_eq!(
        shop.events::<Order>(placed.order_id).await.last().unwrap(),
        "OrderCancelled"
    );
    assert_eq!(
        shop.events::<fulfillment::Inventory>(placed.inventory_id)
            .await
            .last()
            .unwrap(),
        "InventoryReleased"
    );
    assert_eq!(
        shop.events::<billing::Payment>(payment_id).await,
        ["PaymentAuthorized", "PaymentVoided"]
    );
    assert_eq!(
        shop.workflow_events(OrderFulfillment::STREAM_PREFIX, placed.order_id)
            .await
            .last()
            .unwrap(),
        "OrderFulfillmentCompleted"
    );
}

#[tokio::test]
async fn a_customer_who_cancels_before_dispatch_gets_the_stock_and_the_payment_back() {
    let mut shop = Shop::open().await;
    let placed = shop.place_order().await;
    shop.relay().await;
    let payment_id = shop.payment_of(placed.order_id).await;

    shop.send(CommerceCommand::Order(OrderCommand::CancelOrder(
        CancelOrder {
            order_id: placed.order_id,
            reason: "Changed my mind.".to_owned(),
            issued_by_user_id: shop.customer,
        },
    )))
    .await;
    shop.relay().await;

    assert_eq!(
        shop.events::<fulfillment::Inventory>(placed.inventory_id)
            .await
            .last()
            .unwrap(),
        "InventoryReleased"
    );
    assert_eq!(
        shop.events::<billing::Payment>(payment_id).await,
        ["PaymentAuthorized", "PaymentVoided"]
    );
    assert!(
        shop.timeouts()
            .iter()
            .all(|(_, standing)| matches!(standing, Standing::Cancelled { .. })),
        "{:?}",
        shop.timeouts()
    );
    shop.wall.advance(TWO_DAYS + AN_HOUR);
    assert_eq!(shop.run_due().await, 0);
}

#[tokio::test]
async fn a_returned_shipment_goes_back_on_the_shelf_and_its_payment_is_voided() {
    let mut shop = Shop::open().await;
    let placed = shop.place_order().await;
    shop.relay().await;
    let shipment_id = shop.shipment_of(placed.order_id).await;
    shop.ship(shipment_id).await;
    let payment_id = shop.payment_of(placed.order_id).await;

    shop.send(CommerceCommand::Shipment(ShipmentCommand::ReturnShipment(
        ReturnShipment {
            shipment_id,
            reason: "Wrong size.".to_owned(),
        },
    )))
    .await;
    shop.relay().await;

    assert_eq!(
        shop.events::<fulfillment::Inventory>(placed.inventory_id)
            .await,
        [
            "InventoryCreated",
            "InventoryAdjusted",
            "InventoryReserved",
            "InventoryAdjusted"
        ]
    );
    assert_eq!(
        shop.events::<billing::Payment>(payment_id).await,
        ["PaymentAuthorized", "PaymentVoided"]
    );
    assert_eq!(
        shop.workflow_events(ReturnWorkflow::STREAM_PREFIX, placed.order_id)
            .await,
        [
            "ReturnProcessingStarted",
            "InventoryRestockRecorded",
            "PaymentVoidRecorded",
            "ReturnProcessingCompleted"
        ]
    );
}

/// The two timeout entries of `fixtures/wire/csharp/CommandFingerprints.json`.
const CSHARP_TIMEOUTS: [(&str, &str); 2] = [
    (
        "TimeoutAwaitingPaymentForOrder",
        "v1:95E1BB5F5C8F7EDFE02B1365F8DB06B7221547E4BF644D7B8092B2FB01B46A5C",
    ),
    (
        "TimeoutAwaitingDispatchForOrder",
        "v1:702DD763C966A83834B79B8490DFC6767B708B270C899299985C79BA51EFDED6",
    ),
];

#[tokio::test]
async fn a_due_timeout_binds_its_key_to_the_fingerprint_csharp_computes() {
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../fixtures/wire/csharp/CommandFingerprints.json"
    ))
    .unwrap();
    for (command_type, fingerprint) in CSHARP_TIMEOUTS {
        let entry = fixture
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["command_type"] == command_type)
            .unwrap();
        assert_eq!(entry["fingerprint"], fingerprint);
        let stored = entry["stored"].as_str().unwrap();
        // PostgreSQL's jsonb hands the object back with a space after each colon and comma.
        let from_jsonb = stored.replace("\":", "\": ").replace(",\"", ", \"");
        assert_ne!(from_jsonb, stored);
        for payload in [stored, from_jsonb.as_str()] {
            runs_under_the_fingerprint(command_type, fingerprint, entry, payload).await;
        }
    }
}

/// Schedules a C# timeout with the payload text a queue hands back, runs it, and shows the key
/// it claimed is bound to C#'s fingerprint.
async fn runs_under_the_fingerprint(
    command_type: &str,
    fingerprint: &str,
    entry: &serde_json::Value,
    payload: &str,
) {
    let shop = Shop::open().await;
    let scheduled_by = StreamId::new(OrderFulfillment::STREAM_PREFIX, shop.tenant, Uuid::new_v4());
    let key = CommandKey::new(format!("{scheduled_by}:{command_type}")).unwrap();
    shop.commerce
        .adapters()
        .delays
        .schedule(&ScheduledCommand {
            fire_at: shop.wall.now(),
            command_type: command_type.to_owned(),
            payload: payload.to_owned(),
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
        Some(fingerprint),
        "{command_type} from {payload}"
    );
    assert!(claim.completed, "{command_type}");
}

#[tokio::test]
async fn a_due_timeout_under_a_key_bound_elsewhere_fails_and_is_retried() {
    let shop = Shop::open().await;
    let placed_order = Uuid::new_v4();
    let scheduled_by = StreamId::new(OrderFulfillment::STREAM_PREFIX, shop.tenant, placed_order);
    let key = CommandKey::new(format!("{scheduled_by}:await-payment-timeout")).unwrap();
    shop.commerce
        .adapters()
        .keys
        .claim(shop.tenant, &key, "v1:ANOTHER-REQUEST")
        .await
        .unwrap();
    shop.commerce
        .adapters()
        .delays
        .schedule(&ScheduledCommand {
            fire_at: shop.wall.now(),
            command_type: "TimeoutAwaitingPaymentForOrder".to_owned(),
            payload: format!(r#"{{"order_id":"{placed_order}"}}"#),
            correlation_id: Uuid::new_v4(),
            causation_id: Uuid::new_v4(),
            actor_id: OrderFulfillment::ACTOR.id,
            service_name: OrderFulfillment::ACTOR.service_name.to_owned(),
            idempotency_key: key,
            scheduled_by,
            step: "await-payment-timeout".to_owned(),
            tenant: shop.tenant,
        })
        .await
        .unwrap();

    assert_eq!(shop.run_due().await, 1);

    let held = shop.commerce.adapters().delays.commands().unwrap();
    assert_eq!(held.len(), 1);
    assert_eq!(held[0].standing, Standing::Pending);
    assert_eq!(held[0].attempts, 1);
    assert!(
        held[0]
            .last_error
            .as_deref()
            .unwrap()
            .contains("bound to another request"),
        "{:?}",
        held[0].last_error
    );
}

#[tokio::test]
async fn a_timeout_whose_key_already_completed_does_nothing() {
    let mut shop = Shop::open().await;
    let placed = shop.place_order().await;
    let workflow = StreamId::new(
        OrderFulfillment::STREAM_PREFIX,
        shop.tenant,
        placed.order_id,
    );
    // The authorization fails as a fault, so the payment window would close on the order.
    let keys = &shop.commerce.adapters().keys;
    let authorize = CommandKey::new(format!("{workflow}:authorize-payment")).unwrap();
    keys.claim(shop.tenant, &authorize, "v1:ANOTHER-REQUEST")
        .await
        .unwrap();
    // An earlier run of the same timeout already completed its key.
    let timeout = CommandKey::new(format!("{workflow}:await-payment-timeout")).unwrap();
    let ran_before = fingerprint(
        OrderFulfillment::ACTOR.id,
        AuthorizationMode::SystemActor,
        "EventSourcingCqrs.ProcessManagers.OrderFulfillment.TimeoutAwaitingPaymentForOrder",
        &format!(r#"{{"order_id":"{}"}}"#, placed.order_id),
    )
    .unwrap();
    keys.claim(shop.tenant, &timeout, &ran_before)
        .await
        .unwrap();
    keys.record_completion(shop.tenant, &timeout, "TimeoutAwaitingPaymentForOrder")
        .await
        .unwrap();
    assert!(shop.relay_until_refused().await.is_some());

    shop.wall.advance(AN_HOUR);
    let ran = shop.run_due().await;

    assert_eq!(ran, 1, "the queue handed the timeout over");
    assert_eq!(
        shop.events::<Order>(placed.order_id).await.last().unwrap(),
        "OrderPlaced",
        "the timeout ran a second time"
    );
}
