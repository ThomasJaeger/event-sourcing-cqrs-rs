//! The rules above the commerce aggregates, run in memory where C# runs them (ADR 0008).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use access::{AssignRole, RevokeRole, Role, UserRolesCommand};
use application::{AuthorizationMode, CommandContext, Outcome};
use billing::{AuthorizePayment, CapturePayment, PaymentCommand, RefundPayment, VoidPayment};
use commerce::{
    Commerce, CommerceCommand, DispatchError, InMemoryAdapters, InMemorySkuRegistry, OrderLock,
    SkuClaim, SkuRegistry,
};
use fulfillment::{
    AdjustInventory, CreateInventory, DeliverShipment, DispatchShipment, InventoryCommand,
    ReleaseInventory, ReserveInventory, ReturnShipment, ScheduleShipment, ShipmentCommand,
    ShipmentLine,
};
use kernel::{
    Clock, CommandKey, EventCodec, EventStore, RelayedEvent, StreamId, TenantId, Timestamp,
    WorkflowLock,
};
use order_fulfillment::{
    OrderFulfillment, OrderFulfillmentEvent, OrderFulfillmentStarted, ShipmentSchedulingRequested,
};
use process_manager::{Cause, Process, ProcessManager, ProcessManagerRepository};
use sales::{
    AddOrderLine, CancelOrder, DraftOrder, MarkOrderCompleted, Order, OrderCancelled, OrderCommand,
    OrderEvent, PlaceOrder, RemoveOrderLine, SetOrderShippingAddress, ShipOrder,
};
use shared_kernel::{Address, Currency, Decimal, Money};
use uuid::Uuid;

#[derive(Clone, Copy, Debug)]
struct FixedClock;

impl Clock for FixedClock {
    fn now(&self) -> Timestamp {
        Timestamp::parse("2026-03-14T10:00:00.250001Z").unwrap()
    }
}

type Service = Commerce<InMemoryAdapters<FixedClock>>;

/// The actor every user command here is sent as: an administrator, so every command is
/// authorized and the rule under test decides. The id is the C# API fixture's default actor.
/// `tests/authorization.rs` sends as the other roles.
const ADMIN: Uuid = Uuid::from_u128(0x0a9f_7c2e_4d6b_4c1a_9f3e_2b8d_5e7a_1c40);

/// The service, with [`ADMIN`] holding the Admin role in its current-roles read model.
async fn commerce() -> Service {
    let commerce = Commerce::new(InMemoryAdapters::new(FixedClock));
    let operator = CommandContext {
        authorization: AuthorizationMode::Unenforced,
        ..as_user(TenantId::DEFAULT)
    };
    let assign = AssignRole {
        user_id: ADMIN,
        role: Role::Admin,
    };
    commerce
        .dispatch(
            CommerceCommand::UserRoles(UserRolesCommand::AssignRole(assign)),
            &operator,
        )
        .await
        .unwrap();
    for event in commerce.adapters().store.read_all(0, 10).await.unwrap() {
        commerce.deliver(&RelayedEvent::from(event)).await.unwrap();
    }
    commerce
}

/// How long a command that should be waiting for a lock is given to prove it is.
const STILL_WAITING: Duration = Duration::from_millis(300);

fn as_user(tenant: TenantId) -> CommandContext {
    CommandContext {
        command_id: Uuid::new_v4(),
        correlation_id: Uuid::new_v4(),
        actor_id: ADMIN,
        source: "Api".to_owned(),
        tenant,
        authorization: AuthorizationMode::AuthenticatedUser,
        key: None,
    }
}

fn as_system(tenant: TenantId) -> CommandContext {
    CommandContext {
        source: "OrderFulfillment".to_owned(),
        authorization: AuthorizationMode::SystemActor,
        ..as_user(tenant)
    }
}

fn usd(cents: i64) -> Money {
    Money::new(Decimal::new(cents, 2), Currency::USD)
}

fn address() -> Address {
    Address {
        street: "1 Main St".to_owned(),
        city: "Springfield".to_owned(),
        postal_code: "12345".to_owned(),
        country: "US".to_owned(),
    }
}

async fn run(commerce: &Service, command: CommerceCommand, context: &CommandContext) -> Outcome {
    commerce.dispatch(command, context).await.unwrap()
}

fn order(command: OrderCommand) -> CommerceCommand {
    CommerceCommand::Order(command)
}

/// A placed order of one line, as its customer placed it.
struct Placed {
    tenant: TenantId,
    order_id: Uuid,
    line_id: Uuid,
}

async fn placed_order(commerce: &Service, tenant: TenantId) -> Placed {
    let order_id = Uuid::new_v4();
    let line_id = Uuid::new_v4();
    let customer = as_user(tenant);
    run(
        commerce,
        order(OrderCommand::DraftOrder(DraftOrder {
            order_id,
            customer_id: customer.actor_id,
        })),
        &customer,
    )
    .await;
    run(
        commerce,
        order(OrderCommand::AddOrderLine(AddOrderLine {
            order_id,
            line_id,
            sku: "SKU-1".to_owned(),
            quantity: 2,
            unit_price: usd(1250),
        })),
        &customer,
    )
    .await;
    run(
        commerce,
        order(OrderCommand::SetOrderShippingAddress(
            SetOrderShippingAddress {
                order_id,
                shipping_address: address(),
            },
        )),
        &customer,
    )
    .await;
    run(
        commerce,
        order(OrderCommand::PlaceOrder(PlaceOrder { order_id })),
        &customer,
    )
    .await;
    Placed {
        tenant,
        order_id,
        line_id,
    }
}

fn cancel(placed: &Placed) -> CommerceCommand {
    order(OrderCommand::CancelOrder(CancelOrder {
        order_id: placed.order_id,
        reason: "Changed my mind.".to_owned(),
        issued_by_user_id: Uuid::new_v4(),
    }))
}

fn authorize(placed: &Placed) -> CommerceCommand {
    CommerceCommand::Payment(PaymentCommand::AuthorizePayment(AuthorizePayment {
        payment_id: Uuid::new_v4(),
        order_id: placed.order_id,
        amount: usd(2500),
        payment_method_reference: "system-orchestrated".to_owned(),
    }))
}

fn schedule(placed: &Placed, shipment_id: Uuid) -> CommerceCommand {
    CommerceCommand::Shipment(ShipmentCommand::ScheduleShipment(ScheduleShipment {
        shipment_id,
        order_id: placed.order_id,
        destination: address(),
        lines: vec![ShipmentLine {
            order_id: placed.order_id,
            line_id: placed.line_id,
            sku: "SKU-1".to_owned(),
            quantity: 2,
        }],
    }))
}

fn dispatch(shipment_id: Uuid) -> CommerceCommand {
    CommerceCommand::Shipment(ShipmentCommand::DispatchShipment(DispatchShipment {
        shipment_id,
        carrier_reference: "1Z999".to_owned(),
    }))
}

/// Records on the order's fulfillment workflow that it asked for this shipment, as its reaction
/// to the payment does.
async fn fulfillment_tracks(commerce: &Service, placed: &Placed, shipment_id: Uuid) {
    let adapters = commerce.adapters();
    let processes = ProcessManagerRepository::new(&adapters.store, &adapters.clock);
    let stream = StreamId::new(
        OrderFulfillment::STREAM_PREFIX,
        placed.tenant,
        placed.order_id,
    );
    let mut process = Process::<OrderFulfillment>::new(stream);
    process
        .record(OrderFulfillmentEvent::OrderFulfillmentStarted(
            OrderFulfillmentStarted {
                order_id: placed.order_id,
                order_total: usd(2500),
                payment_id: Uuid::new_v4(),
            },
        ))
        .unwrap();
    process
        .record(OrderFulfillmentEvent::ShipmentSchedulingRequested(
            ShipmentSchedulingRequested { shipment_id },
        ))
        .unwrap();
    let cause = Cause {
        event_id: Uuid::new_v4(),
        correlation_id: Uuid::new_v4(),
        tenant: placed.tenant,
        occurred_utc: FixedClock.now(),
    };
    processes.save(&mut process, &cause).await.unwrap();
}

fn rejected_with(result: Result<Outcome, DispatchError>, expected: &str) -> String {
    match result {
        Err(DispatchError::Rejected { code, message }) if code == expected => message,
        other => panic!("expected a rejection {expected}, got {other:?}"),
    }
}

async fn order_events(commerce: &Service, placed: &Placed) -> Vec<OrderEvent> {
    let stream = StreamId::new(
        <Order as kernel::Aggregate>::STREAM_PREFIX,
        placed.tenant,
        placed.order_id,
    );
    commerce
        .adapters()
        .store
        .read_stream(&stream, 0)
        .await
        .unwrap()
        .into_iter()
        .map(|stored| {
            OrderEvent::decode(&stored.event_type, stored.event_version, &stored.payload).unwrap()
        })
        .collect()
}

/// Runs the command while the test holds the order's lock, and shows it finishes only once the
/// lock is let go.
async fn waits_for_the_order_lock(
    commerce: &Service,
    lock: OrderLock,
    command: CommerceCommand,
    context: &CommandContext,
) -> Result<Outcome, DispatchError> {
    let held = commerce.adapters().lock.hold(lock.key()).await.unwrap();
    let released = AtomicBool::new(false);
    let (result, ()) = tokio::join!(
        async {
            let result = commerce.dispatch(command, context).await;
            assert!(
                released.load(Ordering::SeqCst),
                "the command finished while the order's lock was held"
            );
            result
        },
        async {
            tokio::time::sleep(STILL_WAITING).await;
            released.store(true, Ordering::SeqCst);
            commerce.adapters().lock.release(held).await.unwrap();
        }
    );
    result
}

/// Runs the command while the test holds the order's lock, and shows it finishes anyway.
async fn ignores_the_order_lock(
    commerce: &Service,
    lock: OrderLock,
    command: CommerceCommand,
    context: &CommandContext,
) -> Result<Outcome, DispatchError> {
    let held = commerce.adapters().lock.hold(lock.key()).await.unwrap();
    let result = tokio::time::timeout(Duration::from_secs(10), commerce.dispatch(command, context))
        .await
        .expect("the command waited for a lock it does not take");
    commerce.adapters().lock.release(held).await.unwrap();
    result
}

// ---------------------------------------------------------------------------------------------
// The order lock.

#[tokio::test]
async fn every_order_command_waits_for_its_orders_lock() {
    let commerce = commerce().await;
    let tenant = TenantId::DEFAULT;
    let placed = placed_order(&commerce, tenant).await;
    let lock = OrderLock::new(tenant, placed.order_id);
    let order_id = placed.order_id;
    let customer = as_user(tenant);

    // A placed order refuses some of these; each waits for the lock before it is decided.
    for command in [
        OrderCommand::DraftOrder(DraftOrder {
            order_id,
            customer_id: customer.actor_id,
        }),
        OrderCommand::AddOrderLine(AddOrderLine {
            order_id,
            line_id: Uuid::new_v4(),
            sku: "SKU-2".to_owned(),
            quantity: 1,
            unit_price: usd(100),
        }),
        OrderCommand::RemoveOrderLine(RemoveOrderLine {
            order_id,
            line_id: placed.line_id,
        }),
        OrderCommand::SetOrderShippingAddress(SetOrderShippingAddress {
            order_id,
            shipping_address: address(),
        }),
        OrderCommand::PlaceOrder(PlaceOrder { order_id }),
        OrderCommand::CancelOrder(CancelOrder {
            order_id,
            reason: "Changed my mind.".to_owned(),
            issued_by_user_id: customer.actor_id,
        }),
        OrderCommand::ShipOrder(ShipOrder {
            order_id,
            carrier: "UPS".to_owned(),
            tracking_number: "1Z999".to_owned(),
        }),
        OrderCommand::MarkOrderCompleted(MarkOrderCompleted { order_id }),
    ] {
        let result = waits_for_the_order_lock(&commerce, lock, order(command), &customer).await;
        assert!(
            matches!(result, Ok(_) | Err(DispatchError::Rejected { .. })),
            "{result:?}"
        );
    }
}

#[tokio::test]
async fn authorizing_scheduling_and_dispatching_wait_for_the_orders_lock() {
    let commerce = commerce().await;
    let tenant = TenantId::DEFAULT;
    let placed = placed_order(&commerce, tenant).await;
    let lock = OrderLock::new(tenant, placed.order_id);
    let shipment_id = Uuid::new_v4();

    // The workflow authorizes and schedules; an operator dispatches, which the System role may
    // not.
    for (command, context) in [
        (authorize(&placed), as_system(tenant)),
        (schedule(&placed, shipment_id), as_system(tenant)),
        (dispatch(shipment_id), as_user(tenant)),
    ] {
        let result = waits_for_the_order_lock(&commerce, lock, command, &context).await;
        assert!(matches!(result, Ok(Outcome::Decided(_))), "{result:?}");
    }
}

#[tokio::test]
async fn commands_outside_an_orders_workflow_take_no_order_lock() {
    let commerce = commerce().await;
    let tenant = TenantId::DEFAULT;
    let placed = placed_order(&commerce, tenant).await;
    let lock = OrderLock::new(tenant, placed.order_id);
    let system = as_system(tenant);
    let shipment_id = Uuid::new_v4();
    let payment = authorize(&placed);
    let CommerceCommand::Payment(PaymentCommand::AuthorizePayment(authorized)) = &payment else {
        unreachable!()
    };
    let payment_id = authorized.payment_id;
    run(&commerce, payment, &system).await;
    run(&commerce, schedule(&placed, shipment_id), &system).await;
    run(&commerce, dispatch(shipment_id), &as_user(tenant)).await;
    let inventory_id = Uuid::new_v4();
    let user_id = Uuid::new_v4();

    // C# locks only the commands it marks as an order's workflow's. A reservation names an order
    // and still takes no lock.
    for command in [
        create_inventory(inventory_id, "SKU-9"),
        CommerceCommand::Inventory(InventoryCommand::AdjustInventory(AdjustInventory {
            inventory_id,
            quantity_delta: 5,
            reason: "Received stock.".to_owned(),
        })),
        CommerceCommand::Inventory(InventoryCommand::ReserveInventory(ReserveInventory {
            inventory_id,
            order_id: placed.order_id,
            line_id: placed.line_id,
            quantity: 1,
        })),
        CommerceCommand::Inventory(InventoryCommand::ReleaseInventory(ReleaseInventory {
            inventory_id,
            line_id: placed.line_id,
            reason: "Order cancelled.".to_owned(),
        })),
        CommerceCommand::Payment(PaymentCommand::CapturePayment(CapturePayment {
            payment_id,
        })),
        CommerceCommand::Payment(PaymentCommand::RefundPayment(RefundPayment {
            payment_id,
            reason: "Returned.".to_owned(),
        })),
        CommerceCommand::Payment(PaymentCommand::VoidPayment(VoidPayment {
            payment_id,
            reason: "Order cancelled.".to_owned(),
        })),
        CommerceCommand::Shipment(ShipmentCommand::DeliverShipment(DeliverShipment {
            shipment_id,
        })),
        CommerceCommand::Shipment(ShipmentCommand::ReturnShipment(ReturnShipment {
            shipment_id,
            reason: "Damaged.".to_owned(),
        })),
        CommerceCommand::UserRoles(UserRolesCommand::AssignRole(AssignRole {
            user_id,
            role: Role::Support,
        })),
        CommerceCommand::UserRoles(UserRolesCommand::RevokeRole(RevokeRole {
            user_id,
            role: Role::Support,
        })),
    ] {
        // Sent as an administrator, who may send every one of them.
        let result = ignores_the_order_lock(&commerce, lock, command, &as_user(tenant)).await;
        assert!(
            matches!(result, Ok(_) | Err(DispatchError::Rejected { .. })),
            "{result:?}"
        );
    }
}

#[tokio::test]
async fn an_orders_lock_is_its_own_in_its_own_tenant() {
    let commerce = commerce().await;
    let tenant = TenantId::DEFAULT;
    let placed = placed_order(&commerce, tenant).await;
    let other_tenant = TenantId::new(Uuid::new_v4()).unwrap();
    let elsewhere = OrderLock::new(other_tenant, placed.order_id);
    let other_order = OrderLock::new(tenant, Uuid::new_v4());

    for lock in [elsewhere, other_order] {
        let result =
            ignores_the_order_lock(&commerce, lock, authorize(&placed), &as_system(tenant)).await;
        assert!(result.is_ok(), "{result:?}");
    }
}

#[tokio::test]
async fn a_refused_command_lets_its_orders_lock_go() {
    let commerce = commerce().await;
    let tenant = TenantId::DEFAULT;
    let placed = placed_order(&commerce, tenant).await;
    run(&commerce, cancel(&placed), &as_user(tenant)).await;

    let refused = commerce
        .dispatch(authorize(&placed), &as_system(tenant))
        .await;
    rejected_with(refused, "order_cancelled");

    let lock = OrderLock::new(tenant, placed.order_id);
    let taken = tokio::time::timeout(
        Duration::from_secs(10),
        commerce.adapters().lock.hold(lock.key()),
    )
    .await
    .expect("the refusal kept the order's lock")
    .unwrap();
    commerce.adapters().lock.release(taken).await.unwrap();
}

// ---------------------------------------------------------------------------------------------
// A cancelled order goes no further.

#[tokio::test]
async fn a_cancelled_order_is_not_paid_for_scheduled_or_dispatched() {
    let commerce = commerce().await;
    let tenant = TenantId::DEFAULT;
    let placed = placed_order(&commerce, tenant).await;
    let shipment_id = Uuid::new_v4();
    let system = as_system(tenant);
    run(&commerce, schedule(&placed, shipment_id), &system).await;
    run(&commerce, cancel(&placed), &as_user(tenant)).await;

    for (command, context) in [
        (authorize(&placed), &system),
        (schedule(&placed, Uuid::new_v4()), &system),
        (dispatch(shipment_id), &as_user(tenant)),
    ] {
        let message = rejected_with(commerce.dispatch(command, context).await, "order_cancelled");
        assert_eq!(message, "Cannot continue fulfillment of a cancelled order.");
    }
}

#[tokio::test]
async fn dispatching_a_shipment_that_does_not_exist_is_not_found_before_any_lock() {
    let commerce = commerce().await;
    let shipment_id = Uuid::new_v4();

    let result = commerce
        .dispatch(dispatch(shipment_id), &as_user(TenantId::DEFAULT))
        .await;

    match result {
        Err(error @ DispatchError::NotFound { aggregate_id }) => {
            assert_eq!(aggregate_id, shipment_id);
            assert_eq!(
                error.to_string(),
                format!("Aggregate {shipment_id} was not found.")
            );
        }
        other => panic!("expected the shipment not to be found, got {other:?}"),
    }
}

#[tokio::test]
async fn a_command_for_an_order_never_drafted_is_not_found() {
    let commerce = commerce().await;
    let tenant = TenantId::DEFAULT;
    let order_id = Uuid::new_v4();

    let result = commerce
        .dispatch(
            order(OrderCommand::PlaceOrder(PlaceOrder { order_id })),
            &as_user(tenant),
        )
        .await;

    assert!(
        matches!(result, Err(DispatchError::NotFound { aggregate_id }) if aggregate_id == order_id),
        "{result:?}"
    );
}

// ---------------------------------------------------------------------------------------------
// Cancelling an order.

#[tokio::test]
async fn a_workflow_cancelling_a_cancelled_order_succeeds_without_recording_anything() {
    let commerce = commerce().await;
    let tenant = TenantId::DEFAULT;
    let placed = placed_order(&commerce, tenant).await;
    run(&commerce, cancel(&placed), &as_user(tenant)).await;

    let again = run(&commerce, cancel(&placed), &as_system(tenant)).await;

    let Outcome::Decided(handled) = again else {
        panic!("{again:?}")
    };
    assert!(handled.event_ids.is_empty());
    assert_eq!(handled.version, 5);
}

#[tokio::test]
async fn a_customer_cancelling_a_cancelled_order_is_told_so() {
    let commerce = commerce().await;
    let tenant = TenantId::DEFAULT;
    let placed = placed_order(&commerce, tenant).await;
    run(&commerce, cancel(&placed), &as_user(tenant)).await;

    let result = commerce.dispatch(cancel(&placed), &as_user(tenant)).await;

    rejected_with(result, "already_cancelled");
}

#[tokio::test]
async fn an_order_whose_shipment_has_left_cannot_be_cancelled() {
    let commerce = commerce().await;
    let tenant = TenantId::DEFAULT;
    let placed = placed_order(&commerce, tenant).await;
    let shipment_id = Uuid::new_v4();
    let system = as_system(tenant);
    run(&commerce, schedule(&placed, shipment_id), &system).await;
    run(&commerce, dispatch(shipment_id), &as_user(tenant)).await;
    fulfillment_tracks(&commerce, &placed, shipment_id).await;

    for context in [as_user(tenant), system] {
        let message = rejected_with(
            commerce.dispatch(cancel(&placed), &context).await,
            "shipment_dispatched",
        );
        assert_eq!(
            message,
            "Cannot cancel an order whose shipment has already dispatched."
        );
    }
}

#[tokio::test]
async fn an_order_whose_shipment_waits_to_leave_can_be_cancelled() {
    let commerce = commerce().await;
    let tenant = TenantId::DEFAULT;
    let placed = placed_order(&commerce, tenant).await;
    let shipment_id = Uuid::new_v4();
    run(
        &commerce,
        schedule(&placed, shipment_id),
        &as_system(tenant),
    )
    .await;
    fulfillment_tracks(&commerce, &placed, shipment_id).await;

    let result = commerce.dispatch(cancel(&placed), &as_user(tenant)).await;

    assert!(matches!(result, Ok(Outcome::Decided(_))), "{result:?}");
}

#[tokio::test]
async fn a_shipment_asked_for_but_not_yet_scheduled_does_not_stop_a_cancellation() {
    let commerce = commerce().await;
    let tenant = TenantId::DEFAULT;
    let placed = placed_order(&commerce, tenant).await;
    fulfillment_tracks(&commerce, &placed, Uuid::new_v4()).await;

    let result = commerce.dispatch(cancel(&placed), &as_user(tenant)).await;

    assert!(matches!(result, Ok(Outcome::Decided(_))), "{result:?}");
}

#[tokio::test]
async fn a_cancellation_records_the_actor_its_dispatch_established() {
    let commerce = commerce().await;
    let tenant = TenantId::DEFAULT;
    let placed = placed_order(&commerce, tenant).await;
    let customer = as_user(tenant);

    run(&commerce, cancel(&placed), &customer).await;

    let events = order_events(&commerce, &placed).await;
    let Some(OrderEvent::OrderCancelled(OrderCancelled {
        issued_by_user_id, ..
    })) = events.last()
    else {
        panic!("{events:?}")
    };
    assert_eq!(*issued_by_user_id, customer.actor_id);
}

#[tokio::test]
async fn a_keyed_cancellation_repeated_by_a_workflow_answers_from_its_receipt() {
    let commerce = commerce().await;
    let tenant = TenantId::DEFAULT;
    let placed = placed_order(&commerce, tenant).await;
    let workflow = CommandContext {
        key: Some(CommandKey::new("pm-order-fulfillment:cancel").unwrap()),
        ..as_system(tenant)
    };

    let first = run(&commerce, cancel(&placed), &workflow).await;
    let second = run(&commerce, cancel(&placed), &workflow).await;

    assert!(matches!(first, Outcome::Decided(_)), "{first:?}");
    assert_eq!(second, Outcome::AlreadyCommitted);
}

// ---------------------------------------------------------------------------------------------
// One inventory per SKU.

fn create_inventory(inventory_id: Uuid, sku: &str) -> CommerceCommand {
    CommerceCommand::Inventory(InventoryCommand::CreateInventory(CreateInventory {
        inventory_id,
        sku: sku.to_owned(),
    }))
}

#[tokio::test]
async fn a_second_inventory_for_a_sku_is_refused_in_csharps_words() {
    let commerce = commerce().await;
    let tenant = TenantId::DEFAULT;
    let first = Uuid::new_v4();
    let second = Uuid::new_v4();
    run(
        &commerce,
        create_inventory(first, "SKU-1"),
        &as_user(tenant),
    )
    .await;

    let message = rejected_with(
        commerce
            .dispatch(create_inventory(second, "SKU-1"), &as_user(tenant))
            .await,
        "sku_taken",
    );

    assert_eq!(
        message,
        format!(
            "SKU 'SKU-1' or inventory id '{second}' is already assigned to another inventory \
             mapping."
        )
    );
}

#[tokio::test]
async fn each_tenant_keeps_its_own_skus() {
    let commerce = commerce().await;
    run(
        &commerce,
        create_inventory(Uuid::new_v4(), "SKU-1"),
        &as_user(TenantId::DEFAULT),
    )
    .await;

    let elsewhere = commerce
        .dispatch(
            create_inventory(Uuid::new_v4(), "SKU-1"),
            &as_user(TenantId::new(Uuid::new_v4()).unwrap()),
        )
        .await;

    assert!(
        matches!(elsewhere, Ok(Outcome::Decided(_))),
        "{elsewhere:?}"
    );
}

#[tokio::test]
async fn a_sku_the_inventory_refuses_is_never_claimed() {
    let commerce = commerce().await;
    let tenant = TenantId::DEFAULT;
    let inventory_id = Uuid::new_v4();

    let blank = commerce
        .dispatch(create_inventory(inventory_id, "  "), &as_user(tenant))
        .await;
    let created = commerce
        .dispatch(create_inventory(inventory_id, "SKU-1"), &as_user(tenant))
        .await;

    rejected_with(blank, "blank_text");
    assert!(matches!(created, Ok(Outcome::Decided(_))), "{created:?}");
}

#[tokio::test]
async fn other_inventory_commands_claim_nothing() {
    let commerce = commerce().await;
    let tenant = TenantId::DEFAULT;
    let inventory_id = Uuid::new_v4();
    run(
        &commerce,
        create_inventory(inventory_id, "SKU-1"),
        &as_user(tenant),
    )
    .await;

    let adjusted = commerce
        .dispatch(
            CommerceCommand::Inventory(InventoryCommand::AdjustInventory(AdjustInventory {
                inventory_id,
                quantity_delta: 5,
                reason: "Received stock.".to_owned(),
            })),
            &as_user(tenant),
        )
        .await;

    assert!(matches!(adjusted, Ok(Outcome::Decided(_))), "{adjusted:?}");
}

#[tokio::test]
async fn the_registry_claims_a_sku_once_and_an_inventory_once() {
    let registry = InMemorySkuRegistry::default();
    let tenant = TenantId::DEFAULT;
    let inventory = Uuid::new_v4();

    assert_eq!(
        registry.claim(tenant, inventory, "SKU-1").await.unwrap(),
        SkuClaim::Claimed
    );
    assert_eq!(
        registry.claim(tenant, inventory, "SKU-1").await.unwrap(),
        SkuClaim::Claimed,
        "a retried creation claims its SKU again"
    );
    assert_eq!(
        registry
            .claim(tenant, Uuid::new_v4(), "SKU-1")
            .await
            .unwrap(),
        SkuClaim::Taken
    );
    assert_eq!(
        registry.claim(tenant, inventory, "SKU-2").await.unwrap(),
        SkuClaim::Taken,
        "an inventory holds one SKU"
    );
    assert_eq!(
        registry
            .claim(tenant, Uuid::new_v4(), "sku-1")
            .await
            .unwrap(),
        SkuClaim::Claimed,
        "a SKU matches exactly as written"
    );
    assert!(registry.claim(tenant, Uuid::new_v4(), " ").await.is_err());
}
