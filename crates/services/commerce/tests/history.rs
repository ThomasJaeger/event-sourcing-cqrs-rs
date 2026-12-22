//! An order's history, rebuilt from its stream as C#'s `OrderHistoryReader` rebuilds it: every
//! step of an order's life, who may read it, and the streams it refuses to rebuild, each refused
//! in C#'s order.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use std::str::FromStr;

use access::{AssignRole, Role, UserRolesCommand};
use application::{AuthorizationMode, CommandContext};
use billing::{PaymentAuthorized, PaymentEvent};
use commerce::{
    Commerce, CommerceCommand, GetOrderHistory, InMemoryAdapters, IncompleteHistory,
    OrderHistoryView, QueryContext, QueryError,
};
use kernel::{
    Aggregate, Clock, EventCodec, EventMetadata, EventStore, NewEvent, RelayedEvent, StreamId,
    TenantId, Timestamp,
};
use sales::{
    AddOrderLine, DraftOrder, MarkOrderCompleted, Order, OrderCommand, OrderDrafted, OrderEvent,
    OrderLineAdded, OrderLineRemoved, OrderPlaced, OrderStatus, PlaceOrder, RemoveOrderLine,
    SetOrderShippingAddress, ShipOrder,
};
use shared_kernel::{Address, Currency, Decimal, Money, MoneyError};
use uuid::Uuid;

#[derive(Clone, Copy, Debug)]
struct FixedClock;

impl Clock for FixedClock {
    fn now(&self) -> Timestamp {
        at()
    }
}

fn at() -> Timestamp {
    Timestamp::parse("2026-03-14T10:00:00.123456Z").unwrap()
}

struct Shop {
    commerce: Commerce<InMemoryAdapters<FixedClock>>,
}

impl Shop {
    fn open() -> Self {
        Self {
            commerce: Commerce::new(InMemoryAdapters::new(FixedClock)),
        }
    }

    /// A new user holding the roles. Their assignments are relayed to the current-roles read
    /// model, so a test makes its users before it stores anything a read model would refuse.
    async fn user(&self, roles: &[Role]) -> Uuid {
        let user_id = Uuid::new_v4();
        for role in roles {
            self.operate(CommerceCommand::UserRoles(UserRolesCommand::AssignRole(
                AssignRole {
                    user_id,
                    role: *role,
                },
            )))
            .await;
        }
        let store = &self.commerce.adapters().store;
        for event in store.read_all(0, u32::MAX).await.unwrap() {
            self.commerce
                .deliver(&RelayedEvent::from(event))
                .await
                .unwrap();
        }
        user_id
    }

    /// Sends a command as an operator's tool does, its rules applied and no principal checked.
    async fn operate(&self, command: CommerceCommand) {
        let context = CommandContext {
            command_id: Uuid::new_v4(),
            correlation_id: Uuid::new_v4(),
            actor_id: Uuid::new_v4(),
            source: "Api".to_owned(),
            tenant: TenantId::DEFAULT,
            authorization: AuthorizationMode::Unenforced,
            key: None,
        };
        self.commerce.dispatch(command, &context).await.unwrap();
    }

    /// Stores the events in a new order's stream as they are, no rule asked.
    async fn recorded(&self, order_id: Uuid, events: Vec<Stored>) {
        let stream = stream(order_id);
        let events: Vec<NewEvent> = events
            .into_iter()
            .enumerate()
            .map(|(index, stored)| stored.at(&stream, index as u32 + 1))
            .collect();
        self.commerce
            .adapters()
            .store
            .append(&stream, 0, &events)
            .await
            .unwrap();
    }

    async fn history(
        &self,
        order_id: Uuid,
        actor_id: Uuid,
        authorization: AuthorizationMode,
    ) -> Result<Option<OrderHistoryView>, QueryError> {
        let context = QueryContext {
            actor_id,
            tenant: TenantId::DEFAULT,
            authorization,
        };
        self.commerce
            .get_order_history(GetOrderHistory { order_id }, &context)
            .await
    }

    /// The history an operator reads.
    async fn history_for_operator(
        &self,
        order_id: Uuid,
    ) -> Result<Option<OrderHistoryView>, QueryError> {
        self.history(order_id, Uuid::new_v4(), AuthorizationMode::Unenforced)
            .await
    }

    /// Why an operator is refused the history.
    async fn incomplete(&self, order_id: Uuid) -> IncompleteHistory {
        match self.history_for_operator(order_id).await {
            Err(QueryError::HistoryIncomplete {
                stream: refused,
                source,
            }) => {
                assert_eq!(
                    refused,
                    stream(order_id),
                    "the refusal names the order's stream"
                );
                source
            }
            other => panic!("expected an incomplete history, got {other:?}"),
        }
    }
}

/// An event to store, before it has a place in its stream.
struct Stored {
    event_type: String,
    event_version: u16,
    payload: String,
}

impl Stored {
    fn event(event: &impl EventCodec) -> Self {
        Self {
            event_type: event.event_type().to_owned(),
            event_version: event.event_version(),
            payload: event.encode().unwrap(),
        }
    }

    fn raw(event_type: &str, event_version: u16, payload: serde_json::Value) -> Self {
        Self {
            event_type: event_type.to_owned(),
            event_version,
            payload: payload.to_string(),
        }
    }

    fn at(self, stream: &StreamId, version: u32) -> NewEvent {
        let event_id = Uuid::new_v4();
        NewEvent {
            stream_id: stream.clone(),
            stream_version: version,
            event_id,
            event_type: self.event_type,
            event_version: self.event_version,
            payload: self.payload,
            metadata: EventMetadata {
                event_id,
                correlation_id: Uuid::new_v4(),
                causation_id: Uuid::new_v4(),
                actor_id: Uuid::new_v4(),
                source: "Api".to_owned(),
                occurred_utc: at(),
                tenant: stream.tenant(),
                idempotency_key: None,
                command_fingerprint: None,
            },
            occurred_utc: at(),
        }
    }
}

fn stream(order_id: Uuid) -> StreamId {
    StreamId::new(Order::STREAM_PREFIX, TenantId::DEFAULT, order_id)
}

fn usd(amount: &str) -> Money {
    Money::new(Decimal::from_str(amount).unwrap(), Currency::USD)
}

fn address() -> Address {
    Address {
        street: "1 Main St".to_owned(),
        city: "Springfield".to_owned(),
        postal_code: "12345".to_owned(),
        country: "US".to_owned(),
    }
}

fn order(command: OrderCommand) -> CommerceCommand {
    CommerceCommand::Order(command)
}

fn add_line(
    order_id: Uuid,
    line_id: Uuid,
    sku: &str,
    quantity: i32,
    price: &str,
) -> CommerceCommand {
    order(OrderCommand::AddOrderLine(AddOrderLine {
        order_id,
        line_id,
        sku: sku.to_owned(),
        quantity,
        unit_price: usd(price),
    }))
}

fn drafted(order_id: Uuid, customer_id: Uuid) -> Stored {
    Stored::event(&OrderEvent::OrderDrafted(OrderDrafted {
        order_id,
        customer_id,
        drafted_utc: at(),
        channel: "Api".to_owned(),
    }))
}

fn line_added(order_id: Uuid, line_id: Uuid, quantity: i32, unit_price: Money) -> Stored {
    Stored::event(&OrderEvent::OrderLineAdded(OrderLineAdded {
        order_id,
        line_id,
        sku: "SKU-1".to_owned(),
        quantity,
        unit_price,
        added_utc: at(),
    }))
}

fn line_removed(order_id: Uuid, line_id: Uuid) -> Stored {
    Stored::event(&OrderEvent::OrderLineRemoved(OrderLineRemoved {
        order_id,
        line_id,
        removed_utc: at(),
    }))
}

fn placed(order_id: Uuid, customer_id: Uuid) -> Stored {
    Stored::event(&OrderEvent::OrderPlaced(OrderPlaced {
        order_id,
        customer_id,
        total: usd("12.50"),
        placed_utc: at(),
    }))
}

fn payment_authorized(order_id: Uuid) -> Stored {
    Stored::event(&PaymentEvent::PaymentAuthorized(PaymentAuthorized {
        payment_id: Uuid::new_v4(),
        order_id,
        amount: usd("12.50"),
        payment_method_reference: "card-1".to_owned(),
        authorized_utc: at(),
    }))
}

/// A draft followed by `count - 1` removals of a line the order never held.
fn long_stream(order_id: Uuid, customer_id: Uuid, count: usize) -> Vec<Stored> {
    let absent = Uuid::new_v4();
    std::iter::once(drafted(order_id, customer_id))
        .chain((1..count).map(|_| line_removed(order_id, absent)))
        .collect()
}

#[tokio::test]
async fn an_order_s_history_has_a_step_for_every_event_it_records() {
    let shop = Shop::open();
    let customer = Uuid::new_v4();
    let order_id = Uuid::new_v4();
    let (red, blue) = (Uuid::new_v4(), Uuid::new_v4());
    for command in [
        order(OrderCommand::DraftOrder(DraftOrder {
            order_id,
            customer_id: customer,
        })),
        add_line(order_id, red, "SKU-RED", 2, "12.50"),
        add_line(order_id, blue, "SKU-BLUE", 3, "12.345"),
        order(OrderCommand::RemoveOrderLine(RemoveOrderLine {
            order_id,
            line_id: red,
        })),
        order(OrderCommand::SetOrderShippingAddress(
            SetOrderShippingAddress {
                order_id,
                shipping_address: address(),
            },
        )),
        order(OrderCommand::PlaceOrder(PlaceOrder { order_id })),
        order(OrderCommand::ShipOrder(ShipOrder {
            order_id,
            carrier: "UPS".to_owned(),
            tracking_number: "1Z999".to_owned(),
        })),
        order(OrderCommand::MarkOrderCompleted(MarkOrderCompleted {
            order_id,
        })),
    ] {
        shop.operate(command).await;
    }

    let history = shop.history_for_operator(order_id).await.unwrap().unwrap();

    assert_eq!(history.order_id, order_id);
    assert_eq!(
        history.inspection_stream_id, None,
        "only a signed-in user is sent to the tools"
    );
    let steps: Vec<(u32, &str, OrderStatus, String)> = history
        .steps
        .iter()
        .map(|step| {
            (
                step.version,
                step.description.as_str(),
                step.snapshot.status,
                step.total.amount().to_string(),
            )
        })
        .collect();
    use OrderStatus::{Completed, Draft, Placed, Shipped};
    assert_eq!(
        steps,
        [
            (1, "Order draft created", Draft, "0".to_owned()),
            (2, "Added 2 × SKU-RED", Draft, "25.00".to_owned()),
            // 12.345 × 3 is 37.035, which rounds half to even at the cent.
            (3, "Added 3 × SKU-BLUE", Draft, "62.04".to_owned()),
            (4, "Removed 2 × SKU-RED", Draft, "37.04".to_owned()),
            (
                5,
                "Shipping address set to 1 Main St, Springfield",
                Draft,
                "37.04".to_owned()
            ),
            (6, "Order placed", Placed, "37.04".to_owned()),
            (
                7,
                "Order shipped with UPS; tracking 1Z999",
                Shipped,
                "37.04".to_owned()
            ),
            (8, "Order completed", Completed, "37.04".to_owned()),
        ]
    );
    assert!(history.steps.iter().all(|step| step.occurred_utc == at()));

    let both_lines = &history.steps[2].snapshot;
    let lines: Vec<(Uuid, &str, i32, String, String)> = both_lines
        .lines
        .iter()
        .map(|line| {
            (
                line.line_id,
                line.sku.as_str(),
                line.quantity,
                line.unit_price.amount().to_string(),
                line.subtotal.amount().to_string(),
            )
        })
        .collect();
    assert_eq!(
        lines,
        [
            (red, "SKU-RED", 2, "12.50".to_owned(), "25.00".to_owned()),
            (blue, "SKU-BLUE", 3, "12.345".to_owned(), "37.04".to_owned()),
        ],
        "the lines in the order they were added, each with its rounded subtotal"
    );
    assert_eq!(both_lines.shipping_address, None);

    let last = &history.steps[7].snapshot;
    assert_eq!((last.order_id, last.customer_id), (order_id, customer));
    assert_eq!(last.lines.len(), 1);
    assert_eq!(last.shipping_address, Some(address()));
}

#[tokio::test]
async fn the_owner_support_and_administrators_read_a_history_and_a_stranger_finds_none() {
    let shop = Shop::open();
    let owner = shop.user(&[Role::Customer]).await;
    let stranger = shop.user(&[Role::Customer]).await;
    let support = shop.user(&[Role::Support]).await;
    let admin = shop.user(&[Role::Admin]).await;
    let roleless = shop.user(&[]).await;
    let order_id = Uuid::new_v4();
    shop.recorded(
        order_id,
        vec![drafted(order_id, owner), placed(order_id, owner)],
    )
    .await;
    let signed_in = AuthorizationMode::AuthenticatedUser;

    let owned = shop
        .history(order_id, owner, signed_in)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(owned.steps.len(), 2);
    assert_eq!(owned.inspection_stream_id, None);
    assert_eq!(
        shop.history(order_id, stranger, signed_in).await.unwrap(),
        None,
        "another customer's order reads as one that does not exist"
    );
    assert_eq!(
        shop.history(order_id, support, signed_in).await.unwrap(),
        Some(owned.clone()),
        "a user who may view customers reads any order, and is not sent to the event tools"
    );

    let inspected = shop
        .history(order_id, admin, signed_in)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(inspected.steps, owned.steps);
    assert_eq!(
        inspected
            .inspection_stream_id
            .map(|stream| stream.as_str().to_owned()),
        Some(format!("order:{}", order_id.simple())),
        "a user who may open the admin console is given the stream its tools inspect"
    );
    for authorization in [
        AuthorizationMode::SystemActor,
        AuthorizationMode::Unenforced,
    ] {
        assert_eq!(
            shop.history(order_id, admin, authorization).await.unwrap(),
            Some(owned.clone()),
            "only a signed-in user's query is given the stream"
        );
    }

    for asker in [owner, support, admin] {
        assert_eq!(
            shop.history(Uuid::new_v4(), asker, signed_in)
                .await
                .unwrap(),
            None,
            "an order never drafted"
        );
    }
    match shop.history(order_id, roleless, signed_in).await {
        Err(QueryError::Unauthorized { message }) => assert_eq!(
            message,
            "The principal is not authorized to run 'GetOrderHistory'. \
             It requires permission 'ViewOrder'."
        ),
        other => panic!("expected the principal to be refused, got {other:?}"),
    }
}

#[tokio::test]
async fn a_stream_the_order_cannot_be_rebuilt_from_is_incomplete() {
    let shop = Shop::open();
    let customer = Uuid::new_v4();
    let line = Uuid::new_v4();
    let out_of_place = |incomplete: IncompleteHistory| match incomplete {
        IncompleteHistory::OutOfPlace { version, why } => (version, why),
        other => panic!("expected an event out of place, got {other:?}"),
    };

    let unknown = Uuid::new_v4();
    shop.recorded(
        unknown,
        vec![
            drafted(unknown, customer),
            Stored::raw(
                "OrderArchived",
                1,
                serde_json::json!({ "order_id": unknown }),
            ),
        ],
    )
    .await;
    assert!(matches!(
        shop.incomplete(unknown).await,
        IncompleteHistory::Unreadable { .. }
    ));

    let malformed = Uuid::new_v4();
    shop.recorded(
        malformed,
        vec![
            drafted(malformed, customer),
            Stored::raw(
                "OrderLineAdded",
                1,
                serde_json::json!({ "order_id": malformed, "quantity": "three" }),
            ),
        ],
    )
    .await;
    assert!(matches!(
        shop.incomplete(malformed).await,
        IncompleteHistory::Unreadable { .. }
    ));

    let foreign = Uuid::new_v4();
    shop.recorded(
        foreign,
        vec![drafted(foreign, customer), payment_authorized(foreign)],
    )
    .await;
    assert_eq!(
        out_of_place(shop.incomplete(foreign).await),
        (2, "it is another aggregate's event")
    );

    let redrafted = Uuid::new_v4();
    shop.recorded(
        redrafted,
        vec![drafted(redrafted, customer), drafted(redrafted, customer)],
    )
    .await;
    assert_eq!(
        out_of_place(shop.incomplete(redrafted).await),
        (2, "the order is drafted again")
    );

    let doubled = Uuid::new_v4();
    shop.recorded(
        doubled,
        vec![
            drafted(doubled, customer),
            line_added(doubled, line, 1, usd("1.00")),
            line_added(doubled, line, 1, usd("1.00")),
        ],
    )
    .await;
    assert_eq!(
        out_of_place(shop.incomplete(doubled).await),
        (3, "it adds a line the order already holds")
    );

    let elsewhere = Uuid::new_v4();
    shop.recorded(
        elsewhere,
        vec![
            drafted(elsewhere, customer),
            placed(Uuid::new_v4(), customer),
        ],
    )
    .await;
    assert_eq!(
        out_of_place(shop.incomplete(elsewhere).await),
        (2, "it names another order")
    );

    let undrafted = Uuid::new_v4();
    shop.recorded(undrafted, vec![placed(undrafted, customer)])
        .await;
    assert!(matches!(
        shop.incomplete(undrafted).await,
        IncompleteHistory::NoDraft
    ));

    let misdrafted = Uuid::new_v4();
    shop.recorded(misdrafted, vec![drafted(Uuid::new_v4(), customer)])
        .await;
    assert!(matches!(
        shop.incomplete(misdrafted).await,
        IncompleteHistory::NoDraft
    ));

    let euros = Uuid::new_v4();
    shop.recorded(
        euros,
        vec![
            drafted(euros, customer),
            line_added(
                euros,
                line,
                1,
                Money::new(Decimal::new(500, 2), Currency::EUR),
            ),
        ],
    )
    .await;
    assert!(matches!(
        shop.incomplete(euros).await,
        IncompleteHistory::Refused {
            version: 2,
            source: MoneyError::CurrencyMismatch { .. }
        }
    ));

    let overflowing = Uuid::new_v4();
    shop.recorded(
        overflowing,
        vec![
            drafted(overflowing, customer),
            line_added(
                overflowing,
                line,
                2,
                Money::new(Decimal::MAX, Currency::USD),
            ),
        ],
    )
    .await;
    assert!(matches!(
        shop.incomplete(overflowing).await,
        IncompleteHistory::Refused {
            version: 2,
            source: MoneyError::Overflow
        }
    ));
}

#[tokio::test]
async fn a_removed_line_releases_its_id_and_a_line_never_held_is_an_item_removed() {
    let shop = Shop::open();
    let order_id = Uuid::new_v4();
    let line = Uuid::new_v4();
    shop.recorded(
        order_id,
        vec![
            drafted(order_id, Uuid::new_v4()),
            line_removed(order_id, line),
            line_added(order_id, line, 2, usd("3.00")),
            line_removed(order_id, line),
            line_added(order_id, line, 1, usd("4.00")),
        ],
    )
    .await;

    let history = shop.history_for_operator(order_id).await.unwrap().unwrap();

    let described: Vec<&str> = history
        .steps
        .iter()
        .map(|step| step.description.as_str())
        .collect();
    assert_eq!(
        described,
        [
            "Order draft created",
            "Item removed",
            "Added 2 × SKU-1",
            "Removed 2 × SKU-1",
            "Added 1 × SKU-1",
        ]
    );
    assert_eq!(history.steps[4].total, usd("4.00"));
}

#[tokio::test]
async fn ownership_is_read_before_the_rest_of_the_stream() {
    let shop = Shop::open();
    let owner = shop.user(&[Role::Customer]).await;
    let stranger = shop.user(&[Role::Customer]).await;
    let signed_in = AuthorizationMode::AuthenticatedUser;

    // The owner's draft opens the stream, so the owner is told what is wrong after it.
    let broken_later = Uuid::new_v4();
    shop.recorded(
        broken_later,
        vec![
            drafted(broken_later, owner),
            Stored::raw("OrderArchived", 1, serde_json::json!({})),
        ],
    )
    .await;
    assert!(matches!(
        shop.history(broken_later, owner, signed_in).await,
        Err(QueryError::HistoryIncomplete { .. })
    ));
    assert_eq!(
        shop.history(broken_later, stranger, signed_in)
            .await
            .unwrap(),
        None,
        "a stranger cannot tell a broken history from a missing order"
    );

    // Nothing proves whose order a stream is that does not open with its draft.
    let unproven = Uuid::new_v4();
    shop.recorded(
        unproven,
        vec![Stored::raw(
            "OrderDrafted",
            2,
            serde_json::json!({ "order_id": unproven }),
        )],
    )
    .await;
    assert!(matches!(
        shop.incomplete(unproven).await,
        IncompleteHistory::Unreadable { .. }
    ));
    assert_eq!(
        shop.history(unproven, owner, signed_in).await.unwrap(),
        None
    );

    let oversized = Uuid::new_v4();
    shop.recorded(oversized, long_stream(oversized, owner, 501))
        .await;
    assert!(matches!(
        shop.history(oversized, owner, signed_in).await,
        Err(QueryError::HistoryTooLong)
    ));
    assert_eq!(
        shop.history(oversized, stranger, signed_in).await.unwrap(),
        None,
        "a stranger cannot tell an oversized history from a missing order"
    );
}

#[tokio::test]
async fn a_history_rebuilds_at_most_five_hundred_events() {
    let shop = Shop::open();
    let customer = Uuid::new_v4();

    let longest = Uuid::new_v4();
    shop.recorded(longest, long_stream(longest, customer, 500))
        .await;
    let history = shop.history_for_operator(longest).await.unwrap().unwrap();
    assert_eq!(history.steps.len(), 500);
    assert_eq!(history.steps[499].version, 500);
    assert_eq!(history.steps[499].description, "Item removed");

    let too_long = Uuid::new_v4();
    shop.recorded(too_long, long_stream(too_long, customer, 501))
        .await;
    let refused = shop.history_for_operator(too_long).await;
    assert!(
        matches!(refused, Err(QueryError::HistoryTooLong)),
        "{refused:?}"
    );
    assert_eq!(
        refused.unwrap_err().to_string(),
        "This order has more than 500 events. Use the event tools to inspect its history."
    );
}

#[tokio::test]
async fn an_unreadable_event_outranks_the_length_and_the_length_outranks_a_misplaced_event() {
    let shop = Shop::open();
    let customer = Uuid::new_v4();

    // An event that does not read fails the history before its length does.
    let unreadable = Uuid::new_v4();
    let mut events = long_stream(unreadable, customer, 501);
    events[2] = Stored::raw("OrderArchived", 1, serde_json::json!({}));
    shop.recorded(unreadable, events).await;
    assert!(matches!(
        shop.incomplete(unreadable).await,
        IncompleteHistory::Unreadable { .. }
    ));

    // Another aggregate's event reads, so the length fails the history before its place does.
    let misplaced = Uuid::new_v4();
    let mut events = long_stream(misplaced, customer, 501);
    events[9] = payment_authorized(misplaced);
    shop.recorded(misplaced, events).await;
    assert!(matches!(
        shop.history_for_operator(misplaced).await,
        Err(QueryError::HistoryTooLong)
    ));

    // A stream that does not open with the draft fails before its length does.
    let undrafted = Uuid::new_v4();
    let mut events = long_stream(undrafted, customer, 501);
    events[0] = placed(undrafted, customer);
    shop.recorded(undrafted, events).await;
    assert!(matches!(
        shop.incomplete(undrafted).await,
        IncompleteHistory::NoDraft
    ));
}
