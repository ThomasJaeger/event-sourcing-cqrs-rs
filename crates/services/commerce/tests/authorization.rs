//! Who may send which command, and which orders a user may touch or list: the policy checked
//! against C#'s own fixture, then each role's path through the service.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use std::collections::{BTreeMap, BTreeSet};

use access::{AssignRole, Role, UserRolesCommand};
use application::{AuthorizationMode, CommandContext, Outcome};
use billing::{PaymentCommand, RefundPayment};
use commerce::{
    AuthorizeSubscription, Commerce, CommerceCommand, DispatchError, GetAllInventoryDashboard,
    GetCustomerSummary, GetInventoryDashboardBySku, GetOrderDetail, GetOrderThroughput,
    InMemoryAdapters, ListOrders, OrderDetailView, OrderThroughputRow, Permission, QueryContext,
    QueryError, SubscriptionDecision, SubscriptionResource, granted_by, required_for_command,
    required_for_query,
};
use fulfillment::{AdjustInventory, CreateInventory, InventoryCommand};
use kernel::{
    Clock, CommandKey, EventCodec, EventStore, InvalidCommandKey, RelayedEvent, TenantId, Timestamp,
};
use sales::{
    AddOrderLine, CancelOrder, DraftOrder, OrderCommand, OrderEvent, PlaceOrder,
    SetOrderShippingAddress,
};
use serde_json::Value;
use shared_kernel::{Address, Currency, Decimal, Money};
use uuid::Uuid;

const AUTHORIZATION: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../../fixtures/wire/csharp/Authorization.json"
));

#[derive(Clone, Copy, Debug)]
struct FixedClock;

impl Clock for FixedClock {
    fn now(&self) -> Timestamp {
        Timestamp::parse("2026-03-14T10:00:00Z").unwrap()
    }
}

/// The service, and how far its log has been delivered to its read models and workflows.
struct Shop {
    commerce: Commerce<InMemoryAdapters<FixedClock>>,
    delivered: i64,
}

impl Shop {
    fn open() -> Self {
        Self {
            commerce: Commerce::new(InMemoryAdapters::new(FixedClock)),
            delivered: 0,
        }
    }

    /// Delivers every event not yet delivered, oldest first, as the relay does.
    async fn relay(&mut self) {
        loop {
            let store = &self.commerce.adapters().store;
            let batch = store.read_all(self.delivered, 100).await.unwrap();
            if batch.is_empty() {
                return;
            }
            for event in batch {
                let position = event.global_position;
                self.commerce
                    .deliver(&RelayedEvent::from(event))
                    .await
                    .unwrap();
                self.delivered = position;
            }
        }
    }

    /// A new user holding the roles, given them as an operator gives them.
    async fn user(&mut self, roles: &[Role]) -> Uuid {
        let user_id = Uuid::new_v4();
        for role in roles {
            let assign = UserRolesCommand::AssignRole(AssignRole {
                user_id,
                role: *role,
            });
            self.commerce
                .dispatch(
                    CommerceCommand::UserRoles(assign),
                    &context(user_id, AuthorizationMode::Unenforced),
                )
                .await
                .unwrap();
        }
        self.relay().await;
        user_id
    }

    /// Sends a command as a signed-in user.
    async fn send(&self, command: CommerceCommand, actor: Uuid) -> Result<Outcome, DispatchError> {
        self.commerce
            .dispatch(
                command,
                &context(actor, AuthorizationMode::AuthenticatedUser),
            )
            .await
    }

    /// An order the customer drafted and filled, ready to place.
    async fn drafted_by(&self, customer: Uuid) -> Uuid {
        let order_id = Uuid::new_v4();
        let line = AddOrderLine {
            order_id,
            line_id: Uuid::new_v4(),
            sku: "SKU-1".to_owned(),
            quantity: 1,
            unit_price: Money::new(Decimal::new(1250, 2), Currency::USD),
        };
        let address = SetOrderShippingAddress {
            order_id,
            shipping_address: Address {
                street: "1 Main St".to_owned(),
                city: "Springfield".to_owned(),
                postal_code: "12345".to_owned(),
                country: "US".to_owned(),
            },
        };
        for command in [
            draft(order_id, customer),
            order(OrderCommand::AddOrderLine(line)),
            order(OrderCommand::SetOrderShippingAddress(address)),
        ] {
            self.send(command, customer).await.unwrap();
        }
        order_id
    }

    /// An order the customer placed, relayed so the order list shows it.
    async fn placed_by(&mut self, customer: Uuid) -> Uuid {
        let order_id = self.drafted_by(customer).await;
        self.send(place(order_id), customer).await.unwrap();
        self.relay().await;
        order_id
    }

    /// The orders a principal sees on the first page of the order list.
    async fn listed_for(
        &self,
        actor_id: Uuid,
        authorization: AuthorizationMode,
    ) -> Result<BTreeSet<Uuid>, QueryError> {
        let context = QueryContext {
            actor_id,
            tenant: TenantId::DEFAULT,
            authorization,
        };
        let page = ListOrders {
            offset: 0,
            limit: 50,
        };
        let rows = self.commerce.list_orders(page, &context).await?;
        Ok(rows.into_iter().map(|row| row.order_id).collect())
    }
}

fn context(actor_id: Uuid, authorization: AuthorizationMode) -> CommandContext {
    CommandContext {
        command_id: Uuid::new_v4(),
        correlation_id: Uuid::new_v4(),
        actor_id,
        source: "Api".to_owned(),
        tenant: TenantId::DEFAULT,
        authorization,
        key: None,
    }
}

fn order(command: OrderCommand) -> CommerceCommand {
    CommerceCommand::Order(command)
}

fn draft(order_id: Uuid, customer_id: Uuid) -> CommerceCommand {
    order(OrderCommand::DraftOrder(DraftOrder {
        order_id,
        customer_id,
    }))
}

fn place(order_id: Uuid) -> CommerceCommand {
    order(OrderCommand::PlaceOrder(PlaceOrder { order_id }))
}

fn cancel(order_id: Uuid) -> CommerceCommand {
    order(OrderCommand::CancelOrder(CancelOrder {
        order_id,
        reason: "Changed my mind.".to_owned(),
        issued_by_user_id: Uuid::new_v4(),
    }))
}

fn refused(result: Result<Outcome, DispatchError>) -> String {
    match result {
        Err(DispatchError::Unauthorized { message }) => message,
        other => panic!("expected the principal to be refused, got {other:?}"),
    }
}

fn csharp_refusal(command_type: &str, permission: &str) -> String {
    format!(
        "The principal is not authorized to dispatch '{command_type}'. \
         It requires permission '{permission}'."
    )
}

fn names(values: &Value) -> Vec<String> {
    values
        .as_array()
        .unwrap()
        .iter()
        .map(|value| value.as_str().unwrap().to_owned())
        .collect()
}

fn required(entries: &Value) -> BTreeMap<String, String> {
    entries
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| {
            (
                entry["type"].as_str().unwrap().to_owned(),
                entry["permission"].as_str().unwrap().to_owned(),
            )
        })
        .collect()
}

#[test]
fn the_policy_is_csharps() {
    let fixture: Value = serde_json::from_str(AUTHORIZATION).unwrap();

    let permissions: Vec<&str> = Permission::ALL.iter().map(|p| p.name()).collect();
    assert_eq!(permissions, names(&fixture["permissions"]));

    let roles = fixture["roles"].as_array().unwrap();
    assert_eq!(roles.len(), Role::ALL.len());
    for entry in roles {
        let role = Role::from_name(entry["role"].as_str().unwrap()).unwrap();
        let granted: Vec<&str> = granted_by(role).iter().map(|p| p.name()).collect();
        assert_eq!(granted, names(&entry["permissions"]), "{role}");
    }

    let csharp = required(&fixture["commands"]);
    for (command_type, permission) in &csharp {
        assert_eq!(
            required_for_command(command_type).map(Permission::name),
            Some(permission.as_str()),
            "{command_type}"
        );
    }
    // The catalog reads every command C# authorizes, and only the role changes besides, which C#
    // makes outside its pipeline.
    let catalog: BTreeSet<&str> = CommerceCommand::command_types().collect();
    let csharp_types: BTreeSet<&str> = csharp.keys().map(String::as_str).collect();
    let rust_only: BTreeSet<&str> = catalog.difference(&csharp_types).copied().collect();
    assert_eq!(rust_only, BTreeSet::from(["AssignRole", "RevokeRole"]));
    assert!(csharp_types.is_subset(&catalog));
    for command_type in catalog {
        assert!(
            required_for_command(command_type).is_some(),
            "{command_type} declares no permission"
        );
    }

    // Every query C# authorizes, this edition answers, under the permission C# requires.
    let queries = required(&fixture["queries"]);
    assert_eq!(queries.len(), 7);
    for (query_type, permission) in &queries {
        assert_eq!(
            required_for_query(query_type).map(Permission::name),
            Some(permission.as_str()),
            "{query_type}"
        );
    }
    assert_eq!(required_for_query("GetOrderAudit"), None);
}

#[tokio::test]
async fn a_customer_places_and_lists_their_own_order() {
    let mut shop = Shop::open();
    let customer = shop.user(&[Role::Customer]).await;

    let order_id = shop.placed_by(customer).await;

    let listed = shop
        .listed_for(customer, AuthorizationMode::AuthenticatedUser)
        .await;
    assert_eq!(listed.unwrap(), BTreeSet::from([order_id]));
}

#[tokio::test]
async fn a_customer_may_not_draft_an_order_for_someone_else() {
    let mut shop = Shop::open();
    let customer = shop.user(&[Role::Customer]).await;

    let result = shop
        .send(draft(Uuid::new_v4(), Uuid::new_v4()), customer)
        .await;

    assert_eq!(refused(result), csharp_refusal("DraftOrder", "DraftOrder"));
}

#[tokio::test]
async fn a_customer_may_not_touch_another_customers_order() {
    let mut shop = Shop::open();
    let owner = shop.user(&[Role::Customer]).await;
    let other = shop.user(&[Role::Customer]).await;
    let order_id = shop.drafted_by(owner).await;

    let placing = shop.send(place(order_id), other).await;
    let cancelling = shop.send(cancel(order_id), other).await;

    assert_eq!(refused(placing), csharp_refusal("PlaceOrder", "PlaceOrder"));
    assert_eq!(
        refused(cancelling),
        csharp_refusal("CancelOrder", "CancelOrder")
    );
    // The refusals recorded nothing: the owner places the order as drafted.
    shop.send(place(order_id), owner).await.unwrap();
}

// C# reads the order before it checks whose it is, so an order never drafted is not found.
#[tokio::test]
async fn an_order_never_drafted_is_not_found_before_its_owner_is_checked() {
    let mut shop = Shop::open();
    let customer = shop.user(&[Role::Customer]).await;
    let order_id = Uuid::new_v4();

    let result = shop.send(place(order_id), customer).await;

    match result {
        Err(DispatchError::NotFound { aggregate_id }) => assert_eq!(aggregate_id, order_id),
        other => panic!("expected the order not to be found, got {other:?}"),
    }
}

// Roles add up: Customer grants placing, Support grants viewing customers, so a user with both
// may place any customer's order.
#[tokio::test]
async fn a_user_who_may_view_customers_touches_any_order_their_roles_permit() {
    let mut shop = Shop::open();
    let owner = shop.user(&[Role::Customer]).await;
    let agent = shop.user(&[Role::Customer, Role::Support]).await;
    let support = shop.user(&[Role::Support]).await;
    let order_id = shop.drafted_by(owner).await;

    let by_support = shop.send(place(order_id), support).await;
    let by_agent = shop.send(place(order_id), agent).await;

    assert_eq!(
        refused(by_support),
        csharp_refusal("PlaceOrder", "PlaceOrder")
    );
    assert!(matches!(by_agent, Ok(Outcome::Decided(_))), "{by_agent:?}");
}

// Authorization comes before the claim (C# ADR 0028), so a refused attempt leaves its key free.
// Had it been claimed, the request after it would conflict: another actor, another fingerprint.
#[tokio::test]
async fn a_user_with_no_role_is_refused_before_the_key_is_claimed() {
    let mut shop = Shop::open();
    let nobody = Uuid::new_v4();
    let admin = shop.user(&[Role::Admin]).await;
    let order_id = Uuid::new_v4();
    let keyed = |actor_id| CommandContext {
        key: Some(CommandKey::new("draft-the-order").unwrap()),
        ..context(actor_id, AuthorizationMode::AuthenticatedUser)
    };

    let refused_attempt = shop
        .commerce
        .dispatch(draft(order_id, nobody), &keyed(nobody))
        .await;
    let accepted = shop
        .commerce
        .dispatch(draft(order_id, admin), &keyed(admin))
        .await;

    assert_eq!(
        refused(refused_attempt),
        csharp_refusal("DraftOrder", "DraftOrder")
    );
    assert!(matches!(accepted, Ok(Outcome::Decided(_))), "{accepted:?}");
}

#[tokio::test]
async fn a_client_s_key_is_held_to_its_rules_after_the_principal_and_before_the_claim() {
    let mut shop = Shop::open();
    let customer = shop.user(&[Role::Customer]).await;
    let admin = shop.user(&[Role::Admin]).await;
    let inventory_id = Uuid::new_v4();
    let create = || {
        CommerceCommand::Inventory(InventoryCommand::CreateInventory(CreateInventory {
            inventory_id,
            sku: "SKU-KEYED".to_owned(),
        }))
    };
    let signed_in = |actor_id| context(actor_id, AuthorizationMode::AuthenticatedUser);
    let too_long = "k".repeat(201);
    let at_the_limit = "k".repeat(200);

    let customer_attempt = shop
        .commerce
        .dispatch_keyed(create(), signed_in(customer), &too_long)
        .await;
    let admin_attempt = shop
        .commerce
        .dispatch_keyed(create(), signed_in(admin), &too_long)
        .await;
    let first = shop
        .commerce
        .dispatch_keyed(create(), signed_in(admin), &at_the_limit)
        .await;
    let again = shop
        .commerce
        .dispatch_keyed(create(), signed_in(admin), &at_the_limit)
        .await;

    // The customer may not create inventory at all, so the key is never looked at.
    assert_eq!(
        refused(customer_attempt),
        csharp_refusal("CreateInventory", "CreateInventory")
    );
    match admin_attempt {
        Err(error @ DispatchError::InvalidKey(InvalidCommandKey::TooLong)) => {
            assert_eq!(error.to_string(), "Must not exceed 200 UTF-8 bytes.");
        }
        other => panic!("expected the key to be refused, got {other:?}"),
    }
    // Neither refusal claimed the key or decided anything, so the first keyed send decides.
    assert!(matches!(first, Ok(Outcome::Decided(_))), "{first:?}");
    assert!(matches!(again, Ok(Outcome::AlreadyCommitted)), "{again:?}");
    let stream = shop
        .commerce
        .adapters()
        .store
        .read_all(0, 100)
        .await
        .unwrap()
        .into_iter()
        .filter(|event| event.event_type == "InventoryCreated")
        .map(|event| event.metadata.idempotency_key)
        .collect::<Vec<_>>();
    assert_eq!(stream, vec![Some(at_the_limit)]);
}

#[tokio::test]
async fn the_system_role_sends_what_a_workflow_sends_and_nothing_more() {
    let shop = Shop::open();
    let system = context(Uuid::new_v4(), AuthorizationMode::SystemActor);
    let refund = CommerceCommand::Payment(PaymentCommand::RefundPayment(RefundPayment {
        payment_id: Uuid::new_v4(),
        reason: "Returned.".to_owned(),
    }));
    let create = CommerceCommand::Inventory(InventoryCommand::CreateInventory(CreateInventory {
        inventory_id: Uuid::new_v4(),
        sku: "SKU-1".to_owned(),
    }));
    let inventory_id = Uuid::new_v4();
    let restock = CommerceCommand::Inventory(InventoryCommand::AdjustInventory(AdjustInventory {
        inventory_id,
        quantity_delta: 1,
        reason: "Returned to stock.".to_owned(),
    }));

    let refunding = shop.commerce.dispatch(refund, &system).await;
    let creating = shop.commerce.dispatch(create, &system).await;
    let restocking = shop.commerce.dispatch(restock, &system).await;

    assert_eq!(
        refused(refunding),
        csharp_refusal("RefundPayment", "RefundPayment")
    );
    assert_eq!(
        refused(creating),
        csharp_refusal("CreateInventory", "CreateInventory")
    );
    // A restock is the System role's to send, so it reaches the inventory, which never existed.
    assert!(
        matches!(restocking, Err(DispatchError::NotFound { aggregate_id }) if aggregate_id == inventory_id),
        "{restocking:?}"
    );
}

#[tokio::test]
async fn an_unenforced_dispatch_checks_nothing() {
    let shop = Shop::open();
    let operator = context(Uuid::new_v4(), AuthorizationMode::Unenforced);
    let create = CommerceCommand::Inventory(InventoryCommand::CreateInventory(CreateInventory {
        inventory_id: Uuid::new_v4(),
        sku: "SKU-1".to_owned(),
    }));

    let result = shop.commerce.dispatch(create, &operator).await;

    assert!(matches!(result, Ok(Outcome::Decided(_))), "{result:?}");
}

#[tokio::test]
async fn only_a_role_that_may_use_the_admin_console_changes_roles() {
    let mut shop = Shop::open();
    let support = shop.user(&[Role::Support]).await;
    let admin = shop.user(&[Role::Admin]).await;
    let assign = |user_id| {
        CommerceCommand::UserRoles(UserRolesCommand::AssignRole(AssignRole {
            user_id,
            role: Role::Customer,
        }))
    };
    let target = Uuid::new_v4();

    let by_support = shop.send(assign(target), support).await;
    let by_admin = shop.send(assign(target), admin).await;

    assert_eq!(
        refused(by_support),
        csharp_refusal("AssignRole", "AccessAdminConsole")
    );
    assert!(matches!(by_admin, Ok(Outcome::Decided(_))), "{by_admin:?}");
}

#[tokio::test]
async fn a_customer_lists_only_their_own_orders_and_support_lists_every_one() {
    let mut shop = Shop::open();
    let alice = shop.user(&[Role::Customer]).await;
    let bob = shop.user(&[Role::Customer]).await;
    let support = shop.user(&[Role::Support]).await;
    let alices = shop.placed_by(alice).await;
    let bobs = shop.placed_by(bob).await;
    let every_order = BTreeSet::from([alices, bobs]);

    let as_alice = shop.listed_for(alice, AuthorizationMode::AuthenticatedUser);
    let as_bob = shop.listed_for(bob, AuthorizationMode::AuthenticatedUser);
    let as_support = shop.listed_for(support, AuthorizationMode::AuthenticatedUser);
    // A query no signed-in user asks is an operator's, and sees every order.
    let as_system = shop.listed_for(Uuid::new_v4(), AuthorizationMode::SystemActor);

    assert_eq!(as_alice.await.unwrap(), BTreeSet::from([alices]));
    assert_eq!(as_bob.await.unwrap(), BTreeSet::from([bobs]));
    assert_eq!(as_support.await.unwrap(), every_order);
    assert_eq!(as_system.await.unwrap(), every_order);
}

#[tokio::test]
async fn a_user_who_may_not_view_orders_is_refused_the_list() {
    let shop = Shop::open();

    let listed = shop
        .listed_for(Uuid::new_v4(), AuthorizationMode::AuthenticatedUser)
        .await;

    match listed {
        Err(QueryError::Unauthorized { message }) => assert_eq!(
            message,
            "The principal is not authorized to run 'ListOrders'. \
             It requires permission 'ViewOrder'."
        ),
        other => panic!("expected the principal to be refused, got {other:?}"),
    }
}

#[tokio::test]
async fn support_and_administrators_see_the_inventory_dashboard_and_a_customer_does_not() {
    let mut shop = Shop::open();
    let admin = shop.user(&[Role::Admin]).await;
    let support = shop.user(&[Role::Support]).await;
    let customer = shop.user(&[Role::Customer]).await;
    let inventory_id = Uuid::new_v4();
    let create = CommerceCommand::Inventory(InventoryCommand::CreateInventory(CreateInventory {
        inventory_id,
        sku: "SKU-1".to_owned(),
    }));
    let restock = CommerceCommand::Inventory(InventoryCommand::AdjustInventory(AdjustInventory {
        inventory_id,
        quantity_delta: 5,
        reason: "Received from supplier.".to_owned(),
    }));
    shop.send(create, admin).await.unwrap();
    shop.send(restock, admin).await.unwrap();
    shop.relay().await;
    let asked_by = |actor_id| QueryContext {
        actor_id,
        tenant: TenantId::DEFAULT,
        authorization: AuthorizationMode::AuthenticatedUser,
    };
    let sku = |sku: &str| GetInventoryDashboardBySku {
        sku: sku.to_owned(),
    };

    for viewer in [admin, support] {
        let listed = shop
            .commerce
            .get_all_inventory_dashboard(GetAllInventoryDashboard, &asked_by(viewer))
            .await
            .unwrap();
        let stock: Vec<(&str, i32, i32)> = listed
            .iter()
            .map(|row| {
                (
                    row.sku.as_str(),
                    row.on_hand_quantity,
                    row.reserved_quantity,
                )
            })
            .collect();
        assert_eq!(stock, [("SKU-1", 5, 0)]);
        let found = shop
            .commerce
            .get_inventory_dashboard_by_sku(&sku("SKU-1"), &asked_by(viewer))
            .await
            .unwrap();
        assert_eq!(found.map(|row| row.inventory_id), Some(inventory_id));
        let not_found = shop
            .commerce
            .get_inventory_dashboard_by_sku(&sku("sku-1"), &asked_by(viewer))
            .await
            .unwrap();
        assert_eq!(not_found, None, "a SKU matches only as written");
    }

    let listing = shop
        .commerce
        .get_all_inventory_dashboard(GetAllInventoryDashboard, &asked_by(customer))
        .await;
    let finding = shop
        .commerce
        .get_inventory_dashboard_by_sku(&sku("SKU-1"), &asked_by(customer))
        .await;
    assert_eq!(
        query_refused(listing),
        "The principal is not authorized to run 'GetAllInventoryDashboard'. \
         It requires permission 'ViewInventory'."
    );
    assert_eq!(
        query_refused(finding),
        "The principal is not authorized to run 'GetInventoryDashboardBySku'. \
         It requires permission 'ViewInventory'."
    );
}

#[tokio::test]
async fn support_and_administrators_read_a_customer_summary_and_the_customer_does_not() {
    let mut shop = Shop::open();
    let admin = shop.user(&[Role::Admin]).await;
    let support = shop.user(&[Role::Support]).await;
    let customer = shop.user(&[Role::Customer]).await;
    let inventory_id = Uuid::new_v4();
    let create = CommerceCommand::Inventory(InventoryCommand::CreateInventory(CreateInventory {
        inventory_id,
        sku: "SKU-1".to_owned(),
    }));
    let restock = CommerceCommand::Inventory(InventoryCommand::AdjustInventory(AdjustInventory {
        inventory_id,
        quantity_delta: 5,
        reason: "Received from supplier.".to_owned(),
    }));
    shop.send(create, admin).await.unwrap();
    shop.send(restock, admin).await.unwrap();
    shop.placed_by(customer).await;
    let asked_by = |actor_id| QueryContext {
        actor_id,
        tenant: TenantId::DEFAULT,
        authorization: AuthorizationMode::AuthenticatedUser,
    };
    let of = |customer_id| GetCustomerSummary { customer_id };

    for viewer in [admin, support] {
        let summary = shop
            .commerce
            .get_customer_summary(of(customer), &asked_by(viewer))
            .await
            .unwrap()
            .expect("the placement opens the customer's summary");
        assert_eq!(
            (
                summary.customer_id,
                summary.order_count,
                summary.lifetime_value
            ),
            (
                customer,
                1,
                Money::new(Decimal::new(1250, 2), Currency::USD)
            )
        );
        let unseen = shop
            .commerce
            .get_customer_summary(of(Uuid::new_v4()), &asked_by(viewer))
            .await
            .unwrap();
        assert_eq!(unseen, None, "a customer with no placement has no summary");
    }

    // The permission is the whole check, as in C#: even the customer's own summary is refused.
    let own = shop
        .commerce
        .get_customer_summary(of(customer), &asked_by(customer))
        .await;
    assert_eq!(
        query_refused(own),
        "The principal is not authorized to run 'GetCustomerSummary'. \
         It requires permission 'ViewCustomer'."
    );
}

#[tokio::test]
async fn only_administrators_read_the_order_throughput() {
    let mut shop = Shop::open();
    let admin = shop.user(&[Role::Admin]).await;
    let support = shop.user(&[Role::Support]).await;
    let customer = shop.user(&[Role::Customer]).await;
    let inventory_id = Uuid::new_v4();
    let create = CommerceCommand::Inventory(InventoryCommand::CreateInventory(CreateInventory {
        inventory_id,
        sku: "SKU-1".to_owned(),
    }));
    let restock = CommerceCommand::Inventory(InventoryCommand::AdjustInventory(AdjustInventory {
        inventory_id,
        quantity_delta: 5,
        reason: "Received from supplier.".to_owned(),
    }));
    shop.send(create, admin).await.unwrap();
    shop.send(restock, admin).await.unwrap();
    shop.placed_by(customer).await;
    let log = shop
        .commerce
        .adapters()
        .store
        .read_all(0, 1_000)
        .await
        .unwrap();
    let order_events = log
        .iter()
        .filter(|event| OrderEvent::EVENT_TYPES.contains(&event.event_type.as_str()))
        .count();
    assert!(
        order_events >= 4,
        "the draft, its line, its address and the placement at least"
    );
    let asked_by = |actor_id| QueryContext {
        actor_id,
        tenant: TenantId::DEFAULT,
        authorization: AuthorizationMode::AuthenticatedUser,
    };

    // The clock never moves, so every order event counts in the one second it stands at.
    let throughput = shop
        .commerce
        .get_order_throughput(GetOrderThroughput, &asked_by(admin))
        .await
        .unwrap();
    assert_eq!(
        throughput,
        [OrderThroughputRow {
            second_utc: FixedClock.now(),
            count: i64::try_from(order_events).unwrap(),
        }]
    );
    for viewer in [support, customer] {
        let refused = shop
            .commerce
            .get_order_throughput(GetOrderThroughput, &asked_by(viewer))
            .await;
        assert_eq!(
            query_refused(refused),
            "The principal is not authorized to run 'GetOrderThroughput'. \
             It requires permission 'ViewOrderThroughput'."
        );
    }
}

#[tokio::test]
async fn a_customer_reads_the_detail_of_their_own_orders_alone_and_support_reads_any() {
    let mut shop = Shop::open();
    let alice = shop.user(&[Role::Customer]).await;
    let bob = shop.user(&[Role::Customer]).await;
    let support = shop.user(&[Role::Support]).await;
    let alices = shop.placed_by(alice).await;
    let never_drafted = Uuid::new_v4();
    let detail = |actor_id, authorization, order_id| {
        let context = QueryContext {
            actor_id,
            tenant: TenantId::DEFAULT,
            authorization,
        };
        let commerce = &shop.commerce;
        async move {
            commerce
                .get_order_detail(GetOrderDetail { order_id }, &context)
                .await
        }
    };
    let signed_in = AuthorizationMode::AuthenticatedUser;

    let own: OrderDetailView = detail(alice, signed_in, alices).await.unwrap().unwrap();
    assert_eq!(own.header.order_id, alices);
    assert_eq!(own.header.customer_id, alice);
    assert_eq!(own.lines.len(), 1, "{:?}", own.lines);
    let entered: Vec<&str> = own
        .timeline
        .iter()
        .map(|entry| entry.event_type.as_str())
        .take(4)
        .collect();
    assert_eq!(
        entered,
        [
            "OrderDrafted",
            "OrderLineAdded",
            "ShippingAddressSet",
            "OrderPlaced"
        ]
    );

    // Another customer's order reads as one that does not exist, so its existence does not leak.
    assert_eq!(detail(bob, signed_in, alices).await.unwrap(), None);
    assert_eq!(
        detail(support, signed_in, alices).await.unwrap(),
        Some(own.clone()),
        "a user who may view customers reads any order"
    );
    assert_eq!(
        detail(Uuid::new_v4(), AuthorizationMode::SystemActor, alices)
            .await
            .unwrap(),
        Some(own),
        "a query no signed-in user asks is an operator's"
    );
    for asker in [alice, support] {
        assert_eq!(detail(asker, signed_in, never_drafted).await.unwrap(), None);
    }
    assert_eq!(
        query_refused(detail(Uuid::new_v4(), signed_in, alices).await),
        "The principal is not authorized to run 'GetOrderDetail'. \
         It requires permission 'ViewOrder'."
    );
}

/// The message a query was refused with.
fn query_refused<T: std::fmt::Debug>(result: Result<T, QueryError>) -> String {
    match result {
        Err(QueryError::Unauthorized { message }) => message,
        other => panic!("expected the principal to be refused, got {other:?}"),
    }
}

/// The decision on a principal's request to follow the resource, asked in the tenant.
async fn decision(
    shop: &Shop,
    actor_id: Uuid,
    authorization: AuthorizationMode,
    tenant: TenantId,
    resource: SubscriptionResource,
    resource_id: &str,
) -> SubscriptionDecision {
    let context = QueryContext {
        actor_id,
        tenant,
        authorization,
    };
    let request = AuthorizeSubscription {
        resource,
        resource_id: resource_id.to_owned(),
    };
    shop.commerce
        .authorize_subscription(&request, &context)
        .await
        .unwrap()
}

/// Whether the principal may follow the resource in the default tenant. An allowed answer always
/// names the tenant asked in, the one the Web host keys the page's notifications by.
async fn follows(
    shop: &Shop,
    actor_id: Uuid,
    authorization: AuthorizationMode,
    resource: SubscriptionResource,
    resource_id: &str,
) -> bool {
    let tenant = TenantId::DEFAULT;
    match decision(shop, actor_id, authorization, tenant, resource, resource_id).await {
        SubscriptionDecision::Allowed { tenant } => {
            assert_eq!(tenant, TenantId::DEFAULT);
            true
        }
        SubscriptionDecision::Denied => false,
    }
}

/// The route asks in the default tenant alone, so only the service can show that a decision is
/// made, and an allowance granted, in the tenant the context names.
#[tokio::test]
async fn a_subscription_is_decided_and_allowed_in_the_tenant_asked_in() {
    use SubscriptionResource::{CustomerOrders, Order};
    let mut shop = Shop::open();
    let owner = shop.user(&[Role::Customer]).await;
    let support = shop.user(&[Role::Support]).await;
    let order = shop.placed_by(owner).await.to_string();
    let other = TenantId::new(Uuid::from_u128(0xB)).unwrap();
    let user = AuthorizationMode::AuthenticatedUser;

    // The order is the default tenant's, so the other tenant holds no header for its owner.
    assert_eq!(
        decision(&shop, owner, user, other, Order, &order).await,
        SubscriptionDecision::Denied
    );
    assert_eq!(
        decision(&shop, support, user, other, Order, &order).await,
        SubscriptionDecision::Allowed { tenant: other }
    );
    assert_eq!(
        decision(
            &shop,
            owner,
            user,
            other,
            CustomerOrders,
            &owner.to_string()
        )
        .await,
        SubscriptionDecision::Allowed { tenant: other }
    );
}

#[tokio::test]
async fn a_customer_follows_their_own_order_and_orders_and_support_follows_anyones() {
    use SubscriptionResource::{CustomerOrders, Order};
    let mut shop = Shop::open();
    let owner = shop.user(&[Role::Customer]).await;
    let stranger = shop.user(&[Role::Customer]).await;
    let support = shop.user(&[Role::Support]).await;
    let order = shop.placed_by(owner).await.to_string();
    let missing = Uuid::new_v4().to_string();
    let (owner_id, stranger_id) = (owner.to_string(), stranger.to_string());
    let user = AuthorizationMode::AuthenticatedUser;

    assert!(follows(&shop, owner, user, Order, &order).await);
    assert!(!follows(&shop, stranger, user, Order, &order).await);
    assert!(!follows(&shop, owner, user, Order, &missing).await);
    assert!(follows(&shop, support, user, Order, &missing).await);
    assert!(follows(&shop, owner, user, CustomerOrders, &owner_id).await);
    assert!(!follows(&shop, owner, user, CustomerOrders, &stranger_id).await);
    assert!(follows(&shop, support, user, CustomerOrders, &stranger_id).await);
}

#[tokio::test]
async fn an_unenforced_principal_follows_everything_and_the_system_role_nothing() {
    use SubscriptionResource::{CustomerOrders, Inventory, Order, OrderThroughput};
    let mut shop = Shop::open();
    let owner = shop.user(&[Role::Customer]).await;
    let order = shop.placed_by(owner).await.to_string();
    let owner_id = owner.to_string();
    let anyone = Uuid::new_v4();
    for (resource, resource_id) in [
        (Order, order.as_str()),
        (Inventory, "all-inventory"),
        (CustomerOrders, owner_id.as_str()),
        (OrderThroughput, "order-throughput-metrics"),
    ] {
        assert!(
            follows(
                &shop,
                anyone,
                AuthorizationMode::Unenforced,
                resource,
                resource_id
            )
            .await,
            "{resource:?}"
        );
        assert!(
            !follows(
                &shop,
                anyone,
                AuthorizationMode::SystemActor,
                resource,
                resource_id
            )
            .await,
            "{resource:?}"
        );
    }
}
