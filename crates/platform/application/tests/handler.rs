//! The command handler over the in-memory stores: what it appends, the metadata it stamps, how
//! each failure surfaces, and how a keyed command happens once.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use std::borrow::Cow;
use std::str::FromStr;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

use application::{
    AuthorizationMode, CommandContext, CommandHandler, HandleError, Handled, Outcome, Refusal,
    Rules, Verdict, fingerprint,
};
use event_store_memory::{InMemoryEventStore, InMemoryIdempotencyStore};
use kernel::{
    AppendError, Clock, Command, CommandClaim, CommandKey, DomainError, EventCodec, EventMetadata,
    EventStore, IdempotencyStore, NewEvent, ReadError, RecordedEvent, StreamId, StreamWindow,
    TenantId, Timestamp,
};
use sales::{
    AddOrderLine, DraftOrder, Order, OrderCommand, OrderEvent, OrderLineAdded, PlaceOrder,
    SetOrderShippingAddress,
};
use shared_kernel::{Address, Currency, Decimal, Money};
use uuid::Uuid;

struct FixedClock(Timestamp);

impl Clock for FixedClock {
    fn now(&self) -> Timestamp {
        self.0
    }
}

fn now() -> Timestamp {
    Timestamp::parse("2026-03-14T10:00:00.250001Z").unwrap()
}

type Handler = CommandHandler<InMemoryEventStore, FixedClock, InMemoryIdempotencyStore>;

fn handler() -> Handler {
    CommandHandler::new(
        InMemoryEventStore::default(),
        FixedClock(now()),
        InMemoryIdempotencyStore::default(),
    )
}

fn context(tenant: TenantId) -> CommandContext {
    CommandContext {
        command_id: Uuid::new_v4(),
        correlation_id: Uuid::new_v4(),
        actor_id: Uuid::new_v4(),
        source: "Api".to_owned(),
        tenant,
        authorization: AuthorizationMode::AuthenticatedUser,
        key: None,
    }
}

fn keyed(tenant: TenantId, key: &str) -> CommandContext {
    CommandContext {
        key: Some(CommandKey::new(key).unwrap()),
        ..context(tenant)
    }
}

fn decided(outcome: Outcome) -> Handled {
    match outcome {
        Outcome::Decided(handled) => handled,
        Outcome::AlreadyCommitted => panic!("expected a decision, got AlreadyCommitted"),
    }
}

// The fingerprint C# would bind the key to, computed apart from the handler.
fn fingerprint_of<C: Command>(command: &C, context: &CommandContext) -> String {
    let type_name = format!("{}.{}", C::TYPE_NAMESPACE, command.command_type());
    fingerprint(
        context.actor_id,
        context.authorization,
        &type_name,
        &command.encode().unwrap(),
    )
    .unwrap()
}

fn draft(order_id: Uuid) -> OrderCommand {
    OrderCommand::DraftOrder(DraftOrder {
        order_id,
        customer_id: Uuid::new_v4(),
    })
}

fn add_line(order_id: Uuid, unit_price: &str, quantity: i32) -> OrderCommand {
    OrderCommand::AddOrderLine(AddOrderLine {
        order_id,
        line_id: Uuid::new_v4(),
        sku: "SKU-1".to_owned(),
        quantity,
        unit_price: Money::new(Decimal::from_str(unit_price).unwrap(), Currency::USD),
    })
}

fn set_address(order_id: Uuid) -> OrderCommand {
    OrderCommand::SetOrderShippingAddress(SetOrderShippingAddress {
        order_id,
        shipping_address: Address {
            street: "Bahnhofstrasse 1".to_owned(),
            city: "Zürich".to_owned(),
            postal_code: "8001".to_owned(),
            country: "CH".to_owned(),
        },
    })
}

#[tokio::test]
async fn a_draft_is_appended_at_version_one_with_metadata_from_the_command() {
    let handler = handler();
    let context = context(TenantId::DEFAULT);
    let order_id = Uuid::new_v4();

    let handled = decided(
        handler
            .handle::<Order>(draft(order_id), &context)
            .await
            .unwrap(),
    );

    assert_eq!(handled.version, 1);
    assert_eq!(
        handled.stream.as_str(),
        format!("order:{}", order_id.simple())
    );
    let stored = handler
        .store()
        .read_stream(&handled.stream, 0)
        .await
        .unwrap();
    let [event] = stored.as_slice() else {
        panic!("expected one event, got {stored:?}")
    };
    assert_eq!(handled.event_ids, [event.event_id]);
    assert_eq!(
        (event.event_type.as_str(), event.event_version),
        ("OrderDrafted", 2)
    );
    assert_eq!(event.occurred_utc, now());
    assert_eq!(
        event.metadata,
        EventMetadata {
            event_id: event.event_id,
            correlation_id: context.correlation_id,
            causation_id: context.command_id,
            actor_id: context.actor_id,
            source: "Api".to_owned(),
            occurred_utc: now(),
            tenant: TenantId::DEFAULT,
            idempotency_key: None,
            command_fingerprint: None,
        }
    );
    let decoded =
        OrderEvent::decode(&event.event_type, event.event_version, &event.payload).unwrap();
    assert!(matches!(decoded, OrderEvent::OrderDrafted(ref drafted) if drafted.channel == "Api"));
}

#[tokio::test]
async fn each_command_is_decided_against_the_stream_replayed_so_far() {
    let handler = handler();
    let context = context(TenantId::DEFAULT);
    let order_id = Uuid::new_v4();

    for command in [
        draft(order_id),
        add_line(order_id, "1.005", 1),
        add_line(order_id, "0.125", 3),
        set_address(order_id),
        OrderCommand::PlaceOrder(PlaceOrder { order_id }),
    ] {
        handler.handle::<Order>(command, &context).await.unwrap();
    }

    let stream = StreamId::new(sales_prefix(), TenantId::DEFAULT, order_id);
    let stored = handler.store().read_stream(&stream, 0).await.unwrap();
    assert_eq!(
        stored
            .iter()
            .map(|event| event.stream_version)
            .collect::<Vec<_>>(),
        [1, 2, 3, 4, 5]
    );
    let placed = OrderEvent::decode("OrderPlaced", 1, &stored[4].payload).unwrap();
    let OrderEvent::OrderPlaced(placed) = placed else {
        panic!("not a placement")
    };
    // Each subtotal rounds half to even before the sum: 1.00 + 0.38.
    assert_eq!(
        placed.total,
        Money::new(Decimal::from_str("1.38").unwrap(), Currency::USD)
    );
}

#[tokio::test]
async fn a_rejected_command_appends_nothing() {
    let handler = handler();
    let context = context(TenantId::DEFAULT);
    let order_id = Uuid::new_v4();
    handler
        .handle::<Order>(draft(order_id), &context)
        .await
        .unwrap();

    let result = handler
        .handle::<Order>(OrderCommand::PlaceOrder(PlaceOrder { order_id }), &context)
        .await;

    match result {
        Err(HandleError::Rejected(error)) => assert_eq!(error.code(), "no_lines"),
        other => panic!("expected a no_lines rejection, got {other:?}"),
    }
    let stream = StreamId::new(sales_prefix(), TenantId::DEFAULT, order_id);
    assert_eq!(
        handler.store().read_stream(&stream, 0).await.unwrap().len(),
        1
    );
}

#[tokio::test]
async fn a_tenant_command_writes_the_tenant_stream_and_metadata() {
    let handler = handler();
    let tenant = TenantId::new(Uuid::new_v4()).unwrap();
    let order_id = Uuid::new_v4();

    let handled = decided(
        handler
            .handle::<Order>(draft(order_id), &context(tenant))
            .await
            .unwrap(),
    );

    assert_eq!(
        handled.stream.as_str(),
        format!("order:{}:{}", tenant.as_uuid().simple(), order_id.simple())
    );
    let stored = handler
        .store()
        .read_stream(&handled.stream, 0)
        .await
        .unwrap();
    assert_eq!(stored[0].metadata.tenant, tenant);
    let default_stream = StreamId::new(sales_prefix(), TenantId::DEFAULT, order_id);
    assert!(
        handler
            .store()
            .read_stream(&default_stream, 0)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn an_append_that_loses_a_race_surfaces_as_a_concurrency_conflict() {
    let handler = racing_handler();
    let context = context(TenantId::DEFAULT);
    let order_id = Uuid::new_v4();
    handler
        .store()
        .inner
        .append(
            &StreamId::new(sales_prefix(), TenantId::DEFAULT, order_id),
            0,
            &[raw_event(
                order_id,
                1,
                &OrderEvent::OrderDrafted(drafted(order_id)),
            )],
        )
        .await
        .unwrap();

    handler.store().armed.store(true, Ordering::SeqCst);
    let result = handler
        .handle::<Order>(add_line(order_id, "12.50", 1), &context)
        .await;

    assert!(
        matches!(
            result,
            Err(HandleError::Concurrency {
                expected_version: 1,
                ..
            })
        ),
        "{result:?}"
    );
}

#[tokio::test]
async fn a_stream_that_does_not_open_with_a_draft_is_reported_corrupt() {
    let handler = handler();
    let order_id = Uuid::new_v4();
    let line = OrderEvent::OrderLineAdded(OrderLineAdded {
        order_id,
        line_id: Uuid::new_v4(),
        sku: "SKU-1".to_owned(),
        quantity: 1,
        unit_price: Money::new(Decimal::ONE, Currency::USD),
        added_utc: now(),
    });
    let stream = StreamId::new(sales_prefix(), TenantId::DEFAULT, order_id);
    handler
        .store()
        .append(&stream, 0, &[raw_event(order_id, 1, &line)])
        .await
        .unwrap();

    let result = handler
        .handle::<Order>(
            OrderCommand::PlaceOrder(PlaceOrder { order_id }),
            &context(TenantId::DEFAULT),
        )
        .await;

    assert!(
        matches!(result, Err(HandleError::CorruptStream { version: 1, .. })),
        "{result:?}"
    );
}

#[tokio::test]
async fn a_stored_event_this_build_cannot_read_is_reported_by_version() {
    let handler = handler();
    let order_id = Uuid::new_v4();
    let stream = StreamId::new(sales_prefix(), TenantId::DEFAULT, order_id);
    let mut unknown = raw_event(order_id, 1, &OrderEvent::OrderDrafted(drafted(order_id)));
    unknown.event_version = 3;
    handler
        .store()
        .append(&stream, 0, &[unknown])
        .await
        .unwrap();

    let result = handler
        .handle::<Order>(
            OrderCommand::PlaceOrder(PlaceOrder { order_id }),
            &context(TenantId::DEFAULT),
        )
        .await;

    assert!(
        matches!(result, Err(HandleError::Undecodable { version: 1, .. })),
        "{result:?}"
    );
}

#[tokio::test]
async fn events_decided_together_chain_their_causation() {
    let handler = handler();
    let context = context(TenantId::DEFAULT);

    let handled = decided(
        handler
            .handle::<tally::Tally>(
                tally::Count {
                    tally_id: Uuid::new_v4(),
                    times: 3,
                },
                &context,
            )
            .await
            .unwrap(),
    );

    let stored = handler
        .store()
        .read_stream(&handled.stream, 0)
        .await
        .unwrap();
    assert_eq!(
        stored
            .iter()
            .map(|event| event.stream_version)
            .collect::<Vec<_>>(),
        [1, 2, 3]
    );
    assert_eq!(stored[0].metadata.causation_id, context.command_id);
    assert_eq!(stored[1].metadata.causation_id, stored[0].event_id);
    assert_eq!(stored[2].metadata.causation_id, stored[1].event_id);
    assert!(
        stored
            .iter()
            .all(|event| event.metadata.correlation_id == context.correlation_id)
    );
    assert!(
        stored
            .iter()
            .all(|event| event.metadata.event_id == event.event_id)
    );
    assert_eq!(
        handled.event_ids,
        stored
            .iter()
            .map(|event| event.event_id)
            .collect::<Vec<_>>()
    );
}

// ---------------------------------------------------------------------------------------------
// Keyed commands: the C# IdempotencyBehavior and CommittedCommandGuard (ADR 0008).

const DIFFERENT_REQUEST: &str =
    "This key belongs to a different request. Use a new key for a new operation.";
const UNVERIFIED_REQUEST: &str =
    "The original request for this key cannot be verified. Reconcile its outcome before retrying.";

fn key(text: &str) -> CommandKey {
    CommandKey::new(text).unwrap()
}

fn order_stream(order_id: Uuid) -> StreamId {
    StreamId::new(sales_prefix(), TenantId::DEFAULT, order_id)
}

// What the key's claim holds now. Claiming again never rebinds a key, so this only reads.
async fn claim_of<S: EventStore>(
    handler: &CommandHandler<S, FixedClock, InMemoryIdempotencyStore>,
    text: &str,
) -> CommandClaim {
    handler
        .idempotency()
        .claim(TenantId::DEFAULT, &key(text), "v1:PROBE")
        .await
        .unwrap()
}

// An event an earlier attempt of a keyed command appended: its receipt.
fn receipt_event(order_id: Uuid, key: &str, fingerprint: Option<String>) -> NewEvent {
    let mut event = raw_event(order_id, 1, &OrderEvent::OrderDrafted(drafted(order_id)));
    event.metadata.idempotency_key = Some(key.to_owned());
    event.metadata.command_fingerprint = fingerprint;
    event
}

fn assert_conflict(result: &Result<Outcome, HandleError<sales::OrderError>>, unverified: bool) {
    match result {
        Err(error @ HandleError::IdempotencyConflict { unverified: found }) => {
            assert_eq!(*found, unverified, "{error}");
            let message = if unverified {
                UNVERIFIED_REQUEST
            } else {
                DIFFERENT_REQUEST
            };
            assert_eq!(error.to_string(), message);
        }
        other => panic!("expected an idempotency conflict, got {other:?}"),
    }
}

#[tokio::test]
async fn a_keyed_command_stamps_its_key_and_fingerprint_on_every_event() {
    let handler = handler();
    let context = keyed(TenantId::DEFAULT, "count-three");
    let command = tally::Count {
        tally_id: Uuid::new_v4(),
        times: 3,
    };
    let expected = fingerprint_of(&command, &context);

    let handled = decided(
        handler
            .handle::<tally::Tally>(command, &context)
            .await
            .unwrap(),
    );

    let stored = handler
        .store()
        .read_stream(&handled.stream, 0)
        .await
        .unwrap();
    assert_eq!(stored.len(), 3);
    for event in &stored {
        assert_eq!(
            event.metadata.idempotency_key.as_deref(),
            Some("count-three")
        );
        assert_eq!(
            event.metadata.command_fingerprint.as_deref(),
            Some(expected.as_str())
        );
    }
    assert_eq!(
        claim_of(&handler, "count-three").await,
        CommandClaim {
            fingerprint: Some(expected),
            completed: true
        }
    );
}

#[tokio::test]
async fn a_keyed_command_is_bound_to_the_fingerprint_csharp_takes() {
    // The DraftOrder C# fingerprinted in CommandFingerprints.json, sent as C# sent it: the
    // fingerprint the handler stamps is the one C# bound the key to.
    let fixture: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../../fixtures/wire/csharp/CommandFingerprints.json"
        ))
        .unwrap(),
    )
    .unwrap();
    let entry = fixture
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["command_type"] == "DraftOrder")
        .unwrap();
    assert_eq!(entry["authorization_mode"], 1);
    let command = OrderCommand::decode("DraftOrder", entry["stored"].as_str().unwrap()).unwrap();
    let context = CommandContext {
        actor_id: Uuid::parse_str(entry["actor_id"].as_str().unwrap()).unwrap(),
        authorization: AuthorizationMode::AuthenticatedUser,
        ..keyed(TenantId::DEFAULT, "draft-from-csharp")
    };
    let handler = handler();

    let handled = decided(handler.handle::<Order>(command, &context).await.unwrap());

    let stored = handler
        .store()
        .read_stream(&handled.stream, 0)
        .await
        .unwrap();
    assert_eq!(
        stored[0].metadata.command_fingerprint.as_deref(),
        entry["fingerprint"].as_str()
    );
}

#[tokio::test]
async fn the_same_request_sent_again_under_its_key_decides_once() {
    let handler = handler();
    let order_id = Uuid::new_v4();
    let command = draft(order_id);
    let first = keyed(TenantId::DEFAULT, "draft");
    decided(
        handler
            .handle::<Order>(command.clone(), &first)
            .await
            .unwrap(),
    );

    // A retry is a new dispatch of the same request, with ids of its own.
    let retry = CommandContext {
        command_id: Uuid::new_v4(),
        correlation_id: Uuid::new_v4(),
        ..first.clone()
    };
    let outcome = handler.handle::<Order>(command, &retry).await.unwrap();

    assert_eq!(outcome, Outcome::AlreadyCommitted);
    let stored = handler
        .store()
        .read_stream(&order_stream(order_id), 0)
        .await
        .unwrap();
    assert_eq!(stored.len(), 1);
}

#[tokio::test]
async fn a_completed_key_answers_even_when_its_command_recorded_nothing() {
    // Counting zero times records no event, so no receipt: only the completion remembers it.
    let handler = handler();
    let context = keyed(TenantId::DEFAULT, "count-none");
    let tally_id = Uuid::new_v4();
    let first = handler
        .handle::<tally::Tally>(tally::Count { tally_id, times: 0 }, &context)
        .await
        .unwrap();
    assert!(matches!(first, Outcome::Decided(ref handled) if handled.event_ids.is_empty()));

    let again = handler
        .handle::<tally::Tally>(tally::Count { tally_id, times: 0 }, &context)
        .await
        .unwrap();

    assert_eq!(again, Outcome::AlreadyCommitted);
}

#[tokio::test]
async fn a_key_sent_with_another_request_is_refused_before_anything_is_decided() {
    let handler = handler();
    let order_id = Uuid::new_v4();
    let command = draft(order_id);
    let first = keyed(TenantId::DEFAULT, "shared");
    decided(
        handler
            .handle::<Order>(command.clone(), &first)
            .await
            .unwrap(),
    );

    let another_command = handler
        .handle::<Order>(add_line(order_id, "12.50", 1), &first)
        .await;
    let another_actor = handler
        .handle::<Order>(
            command.clone(),
            &CommandContext {
                actor_id: Uuid::new_v4(),
                ..first.clone()
            },
        )
        .await;
    let another_mode = handler
        .handle::<Order>(
            command,
            &CommandContext {
                authorization: AuthorizationMode::SystemActor,
                ..first.clone()
            },
        )
        .await;

    assert_conflict(&another_command, false);
    assert_conflict(&another_actor, false);
    assert_conflict(&another_mode, false);
    let stored = handler
        .store()
        .read_stream(&order_stream(order_id), 0)
        .await
        .unwrap();
    assert_eq!(stored.len(), 1);
}

#[tokio::test]
async fn a_rejected_keyed_command_stays_bound_to_its_request_and_can_be_retried() {
    let handler = handler();
    let order_id = Uuid::new_v4();
    handler
        .handle::<Order>(draft(order_id), &context(TenantId::DEFAULT))
        .await
        .unwrap();
    let place = OrderCommand::PlaceOrder(PlaceOrder { order_id });
    let context = keyed(TenantId::DEFAULT, "place");

    let refused = handler.handle::<Order>(place.clone(), &context).await;

    assert!(
        matches!(refused, Err(HandleError::Rejected(ref error)) if error.code() == "no_lines"),
        "{refused:?}"
    );
    assert_eq!(
        claim_of(&handler, "place").await,
        CommandClaim {
            fingerprint: Some(fingerprint_of(&place, &context)),
            completed: false
        }
    );
    // The key still belongs to the request it was first sent with, though nothing was recorded.
    let other_actor = CommandContext {
        actor_id: Uuid::new_v4(),
        ..context.clone()
    };
    assert_conflict(
        &handler.handle::<Order>(place.clone(), &other_actor).await,
        false,
    );

    for missing in [add_line(order_id, "12.50", 1), set_address(order_id)] {
        handler
            .handle::<Order>(missing, &context_without_key(&context))
            .await
            .unwrap();
    }
    let retried = handler.handle::<Order>(place, &context).await.unwrap();

    assert!(matches!(retried, Outcome::Decided(ref handled) if handled.version == 4));
    assert!(claim_of(&handler, "place").await.completed);
}

fn context_without_key(context: &CommandContext) -> CommandContext {
    CommandContext {
        key: None,
        ..context.clone()
    }
}

#[tokio::test]
async fn a_receipt_on_the_stream_answers_a_retry_whose_completion_was_lost() {
    // The first attempt appended its events and stopped before recording its completion.
    let handler = handler();
    let order_id = Uuid::new_v4();
    let command = draft(order_id);
    let context = keyed(TenantId::DEFAULT, "draft-lost");
    let expected = fingerprint_of(&command, &context);
    handler
        .store()
        .append(
            &order_stream(order_id),
            0,
            &[receipt_event(
                order_id,
                "draft-lost",
                Some(expected.clone()),
            )],
        )
        .await
        .unwrap();

    let outcome = handler.handle::<Order>(command, &context).await.unwrap();

    assert_eq!(outcome, Outcome::AlreadyCommitted);
    let stored = handler
        .store()
        .read_stream(&order_stream(order_id), 0)
        .await
        .unwrap();
    assert_eq!(stored.len(), 1);
    // The completion the first attempt lost is recorded now.
    assert_eq!(
        claim_of(&handler, "draft-lost").await,
        CommandClaim {
            fingerprint: Some(expected),
            completed: true
        }
    );
}

#[tokio::test]
async fn a_receipt_left_by_another_request_refuses_the_key() {
    let handler = handler();
    let order_id = Uuid::new_v4();
    let other_request = format!("v1:{}", "0".repeat(64));
    handler
        .store()
        .append(
            &order_stream(order_id),
            0,
            &[receipt_event(order_id, "taken", Some(other_request))],
        )
        .await
        .unwrap();

    let result = handler
        .handle::<Order>(draft(order_id), &keyed(TenantId::DEFAULT, "taken"))
        .await;

    assert_conflict(&result, false);
    assert!(!claim_of(&handler, "taken").await.completed);
}

#[tokio::test]
async fn a_receipt_without_a_fingerprint_cannot_be_verified() {
    let handler = handler();
    let order_id = Uuid::new_v4();
    handler
        .store()
        .append(
            &order_stream(order_id),
            0,
            &[receipt_event(order_id, "unverified", None)],
        )
        .await
        .unwrap();

    let result = handler
        .handle::<Order>(draft(order_id), &keyed(TenantId::DEFAULT, "unverified"))
        .await;

    assert_conflict(&result, true);
}

#[tokio::test]
async fn a_key_completed_before_its_request_was_kept_cannot_be_verified() {
    // A completion recorded before claims kept the request's fingerprint, as older C# wrote it.
    let handler = handler();
    let order_id = Uuid::new_v4();
    assert!(
        handler
            .idempotency()
            .record_completion(TenantId::DEFAULT, &key("legacy"), "DraftOrder")
            .await
            .unwrap()
    );

    let result = handler
        .handle::<Order>(draft(order_id), &keyed(TenantId::DEFAULT, "legacy"))
        .await;

    assert_conflict(&result, true);
    let stored = handler
        .store()
        .read_stream(&order_stream(order_id), 0)
        .await
        .unwrap();
    assert!(stored.is_empty());
}

#[tokio::test]
async fn each_key_on_a_stream_answers_for_its_own_request() {
    // The draft's receipt is on the stream, under its own key. The line added under another key
    // is a request of its own, and decides.
    let handler = handler();
    let order_id = Uuid::new_v4();
    let draft_context = keyed(TenantId::DEFAULT, "draft");
    decided(
        handler
            .handle::<Order>(draft(order_id), &draft_context)
            .await
            .unwrap(),
    );

    let line = handler
        .handle::<Order>(
            add_line(order_id, "12.50", 1),
            &keyed(TenantId::DEFAULT, "line"),
        )
        .await
        .unwrap();

    assert!(matches!(line, Outcome::Decided(ref handled) if handled.version == 2));
}

#[tokio::test]
async fn a_key_belongs_to_one_tenant() {
    let handler = handler();
    let tenant = TenantId::new(Uuid::new_v4()).unwrap();

    let here = handler
        .handle::<Order>(draft(Uuid::new_v4()), &keyed(TenantId::DEFAULT, "same-key"))
        .await
        .unwrap();
    let there = handler
        .handle::<Order>(draft(Uuid::new_v4()), &keyed(tenant, "same-key"))
        .await
        .unwrap();

    assert!(matches!(here, Outcome::Decided(_)));
    assert!(matches!(there, Outcome::Decided(_)));
}

// The stream the racing tests write to: a draft at version one, appended past every rule.
async fn drafted_for_a_race(
    handler: &CommandHandler<RacingStore, FixedClock, InMemoryIdempotencyStore>,
    order_id: Uuid,
) {
    handler
        .store()
        .inner
        .append(
            &order_stream(order_id),
            0,
            &[raw_event(
                order_id,
                1,
                &OrderEvent::OrderDrafted(drafted(order_id)),
            )],
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn an_attempt_that_loses_the_race_to_its_own_twin_answers_already_committed() {
    let handler = racing_handler();
    let order_id = Uuid::new_v4();
    drafted_for_a_race(&handler, order_id).await;
    let command = add_line(order_id, "12.50", 1);
    let context = keyed(TenantId::DEFAULT, "add-line");
    let expected = fingerprint_of(&command, &context);
    *handler.store().rival_receipt.lock().unwrap() =
        Some(("add-line".to_owned(), Some(expected.clone())));
    handler.store().armed.store(true, Ordering::SeqCst);

    let outcome = handler.handle::<Order>(command, &context).await.unwrap();

    assert_eq!(outcome, Outcome::AlreadyCommitted);
    let stored = handler
        .store()
        .read_stream(&order_stream(order_id), 0)
        .await
        .unwrap();
    assert_eq!(stored.len(), 2);
    assert_eq!(
        claim_of(&handler, "add-line").await,
        CommandClaim {
            fingerprint: Some(expected),
            completed: true
        }
    );
}

#[tokio::test]
async fn a_racing_writer_that_left_another_requests_receipt_is_a_conflict() {
    let handler = racing_handler();
    let order_id = Uuid::new_v4();
    drafted_for_a_race(&handler, order_id).await;
    *handler.store().rival_receipt.lock().unwrap() = Some((
        "add-line".to_owned(),
        Some(format!("v1:{}", "F".repeat(64))),
    ));
    handler.store().armed.store(true, Ordering::SeqCst);

    let result = handler
        .handle::<Order>(
            add_line(order_id, "12.50", 1),
            &keyed(TenantId::DEFAULT, "add-line"),
        )
        .await;

    assert_conflict(&result, false);
}

#[tokio::test]
async fn an_unrelated_racing_writer_is_a_concurrency_conflict_for_a_keyed_command_too() {
    let handler = racing_handler();
    let order_id = Uuid::new_v4();
    drafted_for_a_race(&handler, order_id).await;
    handler.store().armed.store(true, Ordering::SeqCst);

    let result = handler
        .handle::<Order>(
            add_line(order_id, "12.50", 1),
            &keyed(TenantId::DEFAULT, "add-line"),
        )
        .await;

    assert!(
        matches!(
            result,
            Err(HandleError::Concurrency {
                expected_version: 1,
                ..
            })
        ),
        "{result:?}"
    );
    assert!(!claim_of(&handler, "add-line").await.completed);
}

// ---------------------------------------------------------------------------------------------
// Rules above the aggregate, run where C#'s pipeline runs them (ADR 0008).

const REFUSAL: Refusal = Refusal {
    code: "test_rule",
    message: Cow::Borrowed("A rule above the aggregate refused."),
};

/// Rules that write down when each point runs and what the command's key held at that moment.
struct Recorder<'h> {
    handler: &'h Handler,
    log: Mutex<Vec<String>>,
    refuse_on_entering: bool,
    refuse_before_loading: bool,
    verdict: Result<Verdict, Refusal>,
    refuse_after_deciding: bool,
}

impl<'h> Recorder<'h> {
    fn new(handler: &'h Handler) -> Self {
        Self {
            handler,
            log: Mutex::new(Vec::new()),
            refuse_on_entering: false,
            refuse_before_loading: false,
            verdict: Ok(Verdict::Decide),
            refuse_after_deciding: false,
        }
    }

    async fn note(&self, point: &str, context: &CommandContext) {
        let entry = match &context.key {
            None => point.to_owned(),
            Some(key) => {
                let claim = self
                    .handler
                    .idempotency()
                    .claim(context.tenant, key, "v1:PROBE")
                    .await
                    .unwrap();
                format!(
                    "{point}: bound {}, completed {}",
                    claim.fingerprint.is_some(),
                    claim.completed
                )
            }
        };
        self.log.lock().unwrap().push(entry);
    }

    fn log(&self) -> Vec<String> {
        self.log.lock().unwrap().clone()
    }
}

impl Rules<Order> for Recorder<'_> {
    type Held = CommandContext;

    async fn enter(
        &self,
        _: &OrderCommand,
        context: &CommandContext,
    ) -> Result<CommandContext, HandleError<sales::OrderError>> {
        self.note("enter", context).await;
        if self.refuse_on_entering {
            return Err(HandleError::Refused(REFUSAL));
        }
        Ok(context.clone())
    }

    async fn before_load(
        &self,
        _: &OrderCommand,
        context: &CommandContext,
    ) -> Result<(), HandleError<sales::OrderError>> {
        self.note("before_load", context).await;
        if self.refuse_before_loading {
            return Err(HandleError::Refused(REFUSAL));
        }
        Ok(())
    }

    async fn before_decide(
        &self,
        _: &Order,
        _: &OrderCommand,
        context: &CommandContext,
    ) -> Result<Verdict, HandleError<sales::OrderError>> {
        self.note("before_decide", context).await;
        self.verdict.clone().map_err(HandleError::Refused)
    }

    async fn after_decide(
        &self,
        decided: &[OrderEvent],
        context: &CommandContext,
    ) -> Result<(), HandleError<sales::OrderError>> {
        let types: Vec<&str> = decided.iter().map(EventCodec::event_type).collect();
        self.note(&format!("after_decide {types:?}"), context).await;
        if self.refuse_after_deciding {
            return Err(HandleError::Refused(REFUSAL));
        }
        Ok(())
    }

    async fn leave(&self, held: CommandContext) -> Result<(), HandleError<sales::OrderError>> {
        self.note("leave", &held).await;
        Ok(())
    }
}

#[tokio::test]
async fn the_rules_run_after_the_claim_and_let_go_before_the_completion() {
    let handler = handler();
    let rules = Recorder::new(&handler);
    let context = keyed(TenantId::DEFAULT, "ruled");

    let outcome = handler
        .handle_with::<Order, _>(draft(Uuid::new_v4()), &context, &rules)
        .await
        .unwrap();

    assert!(matches!(outcome, Outcome::Decided(ref handled) if handled.version == 1));
    assert_eq!(
        rules.log(),
        [
            "enter: bound true, completed false",
            "before_load: bound true, completed false",
            "before_decide: bound true, completed false",
            "after_decide [\"OrderDrafted\"]: bound true, completed false",
            "leave: bound true, completed false",
        ]
    );
    assert!(claim_of(&handler, "ruled").await.completed);
}

#[tokio::test]
async fn a_refusal_on_entering_decides_nothing_and_holds_nothing() {
    let handler = handler();
    let mut rules = Recorder::new(&handler);
    rules.refuse_on_entering = true;
    let order_id = Uuid::new_v4();

    let result = handler
        .handle_with::<Order, _>(
            draft(order_id),
            &keyed(TenantId::DEFAULT, "refused"),
            &rules,
        )
        .await;

    assert!(
        matches!(result, Err(HandleError::Refused(ref refusal)) if *refusal == REFUSAL),
        "{result:?}"
    );
    assert_eq!(rules.log(), ["enter: bound true, completed false"]);
    let stored = handler
        .store()
        .read_stream(&order_stream(order_id), 0)
        .await
        .unwrap();
    assert!(stored.is_empty());
    assert!(!claim_of(&handler, "refused").await.completed);
}

#[tokio::test]
async fn a_refusal_before_loading_answers_ahead_of_a_receipt_and_lets_go() {
    // C# refuses to continue a cancelled order before its repository looks for the receipt.
    let handler = handler();
    let order_id = Uuid::new_v4();
    let command = draft(order_id);
    let context = keyed(TenantId::DEFAULT, "refused-early");
    handler
        .store()
        .append(
            &order_stream(order_id),
            0,
            &[receipt_event(
                order_id,
                "refused-early",
                Some(fingerprint_of(&command, &context)),
            )],
        )
        .await
        .unwrap();
    let mut rules = Recorder::new(&handler);
    rules.refuse_before_loading = true;

    let result = handler
        .handle_with::<Order, _>(command, &context, &rules)
        .await;

    assert!(
        matches!(result, Err(HandleError::Refused(ref refusal)) if *refusal == REFUSAL),
        "{result:?}"
    );
    assert_eq!(
        rules.log(),
        [
            "enter: bound true, completed false",
            "before_load: bound true, completed false",
            "leave: bound true, completed false",
        ]
    );
    assert!(!claim_of(&handler, "refused-early").await.completed);
}

#[tokio::test]
async fn a_refusal_before_deciding_lets_go_and_records_nothing() {
    let handler = handler();
    let mut rules = Recorder::new(&handler);
    rules.verdict = Err(REFUSAL);
    let order_id = Uuid::new_v4();

    let result = handler
        .handle_with::<Order, _>(draft(order_id), &context(TenantId::DEFAULT), &rules)
        .await;

    assert!(
        matches!(result, Err(HandleError::Refused(ref refusal)) if *refusal == REFUSAL),
        "{result:?}"
    );
    assert_eq!(
        rules.log(),
        ["enter", "before_load", "before_decide", "leave"]
    );
    let stored = handler
        .store()
        .read_stream(&order_stream(order_id), 0)
        .await
        .unwrap();
    assert!(stored.is_empty());
}

#[tokio::test]
async fn a_refusal_after_deciding_appends_nothing_and_leaves_the_key_open() {
    let handler = handler();
    let mut rules = Recorder::new(&handler);
    rules.refuse_after_deciding = true;
    let order_id = Uuid::new_v4();

    let result = handler
        .handle_with::<Order, _>(
            draft(order_id),
            &keyed(TenantId::DEFAULT, "refused-late"),
            &rules,
        )
        .await;

    assert!(
        matches!(result, Err(HandleError::Refused(ref refusal)) if *refusal == REFUSAL),
        "{result:?}"
    );
    assert_eq!(
        rules.log(),
        [
            "enter: bound true, completed false",
            "before_load: bound true, completed false",
            "before_decide: bound true, completed false",
            "after_decide [\"OrderDrafted\"]: bound true, completed false",
            "leave: bound true, completed false",
        ]
    );
    let stored = handler
        .store()
        .read_stream(&order_stream(order_id), 0)
        .await
        .unwrap();
    assert!(stored.is_empty());
    assert!(!claim_of(&handler, "refused-late").await.completed);
}

#[tokio::test]
async fn a_rejection_by_the_aggregate_never_reaches_the_rules_after_deciding() {
    let handler = handler();
    let rules = Recorder::new(&handler);
    let order_id = Uuid::new_v4();
    let place = OrderCommand::PlaceOrder(PlaceOrder { order_id });

    let result = handler
        .handle_with::<Order, _>(place, &context(TenantId::DEFAULT), &rules)
        .await;

    assert!(
        matches!(result, Err(HandleError::Rejected(_))),
        "{result:?}"
    );
    assert_eq!(
        rules.log(),
        ["enter", "before_load", "before_decide", "leave"]
    );
}

#[tokio::test]
async fn a_quiet_verdict_succeeds_without_deciding_and_completes_the_key() {
    let handler = handler();
    let order_id = Uuid::new_v4();
    handler
        .handle::<Order>(draft(order_id), &context(TenantId::DEFAULT))
        .await
        .unwrap();
    let mut rules = Recorder::new(&handler);
    rules.verdict = Ok(Verdict::Quiet);
    let place = OrderCommand::PlaceOrder(PlaceOrder { order_id });
    let context = keyed(TenantId::DEFAULT, "quiet");

    // Placing an order with no lines is refused, so only the verdict can make this succeed.
    let outcome = handler
        .handle_with::<Order, _>(place.clone(), &context, &rules)
        .await
        .unwrap();
    let retried = handler
        .handle_with::<Order, _>(place, &context, &rules)
        .await
        .unwrap();

    assert_eq!(
        outcome,
        Outcome::Decided(Handled {
            stream: order_stream(order_id),
            version: 1,
            event_ids: Vec::new(),
        })
    );
    assert_eq!(retried, Outcome::AlreadyCommitted);
    assert_eq!(
        rules.log(),
        [
            "enter: bound true, completed false",
            "before_load: bound true, completed false",
            "before_decide: bound true, completed false",
            "leave: bound true, completed false",
        ],
        "a quiet verdict decides nothing, and the retry ran no rule"
    );
}

#[tokio::test]
async fn a_receipt_answers_before_the_rules_that_need_the_aggregate() {
    // C#'s repository checks the receipt as it loads, before a handler's own rules run.
    let handler = handler();
    let order_id = Uuid::new_v4();
    let command = draft(order_id);
    let context = keyed(TenantId::DEFAULT, "receipted");
    handler
        .store()
        .append(
            &order_stream(order_id),
            0,
            &[receipt_event(
                order_id,
                "receipted",
                Some(fingerprint_of(&command, &context)),
            )],
        )
        .await
        .unwrap();
    let rules = Recorder::new(&handler);

    let outcome = handler
        .handle_with::<Order, _>(command, &context, &rules)
        .await
        .unwrap();

    assert_eq!(outcome, Outcome::AlreadyCommitted);
    assert_eq!(
        rules.log(),
        [
            "enter: bound true, completed false",
            "before_load: bound true, completed false",
            "leave: bound true, completed false",
        ]
    );
}

/// Rules that remember the count the replayed tally showed them.
#[derive(Default)]
struct CountSeen(Mutex<Option<u32>>);

impl Rules<tally::Tally> for CountSeen {
    type Held = ();

    async fn enter(
        &self,
        _: &tally::Count,
        _: &CommandContext,
    ) -> Result<(), HandleError<tally::NoRule>> {
        Ok(())
    }

    async fn before_decide(
        &self,
        state: &tally::Tally,
        _: &tally::Count,
        _: &CommandContext,
    ) -> Result<Verdict, HandleError<tally::NoRule>> {
        *self.0.lock().unwrap() = Some(state.count());
        Ok(Verdict::Decide)
    }

    async fn leave(&self, (): ()) -> Result<(), HandleError<tally::NoRule>> {
        Ok(())
    }
}

#[tokio::test]
async fn the_rules_see_the_aggregate_as_replayed() {
    let handler = handler();
    let tally_id = Uuid::new_v4();
    let context = context(TenantId::DEFAULT);
    handler
        .handle::<tally::Tally>(tally::Count { tally_id, times: 2 }, &context)
        .await
        .unwrap();
    let rules = CountSeen::default();

    handler
        .handle_with::<tally::Tally, _>(tally::Count { tally_id, times: 1 }, &context, &rules)
        .await
        .unwrap();

    assert_eq!(*rules.0.lock().unwrap(), Some(2));
}

// ---------------------------------------------------------------------------------------------

fn sales_prefix() -> kernel::StreamPrefix {
    <Order as kernel::Aggregate>::STREAM_PREFIX
}

fn drafted(order_id: Uuid) -> sales::OrderDrafted {
    sales::OrderDrafted {
        order_id,
        customer_id: Uuid::new_v4(),
        drafted_utc: now(),
        channel: "Api".to_owned(),
    }
}

// An event written straight to the store, bypassing every rule, as a defective writer would.
fn raw_event(order_id: Uuid, version: u32, event: &OrderEvent) -> NewEvent {
    let event_id = Uuid::new_v4();
    NewEvent {
        stream_id: StreamId::new(sales_prefix(), TenantId::DEFAULT, order_id),
        stream_version: version,
        event_id,
        event_type: event.event_type().to_owned(),
        event_version: event.event_version(),
        payload: event.encode().unwrap(),
        metadata: EventMetadata {
            event_id,
            correlation_id: Uuid::new_v4(),
            causation_id: Uuid::new_v4(),
            actor_id: Uuid::new_v4(),
            source: "Test".to_owned(),
            occurred_utc: now(),
            tenant: TenantId::DEFAULT,
            idempotency_key: None,
            command_fingerprint: None,
        },
        occurred_utc: now(),
    }
}

/// A store that, once armed, lets a competing writer append to the same stream just before the
/// handler's own append arrives. The rival may carry a receipt: a key and a fingerprint.
#[derive(Default)]
struct RacingStore {
    inner: InMemoryEventStore,
    armed: AtomicBool,
    rival_receipt: Mutex<Option<(String, Option<String>)>>,
}

fn racing_handler() -> CommandHandler<RacingStore, FixedClock, InMemoryIdempotencyStore> {
    CommandHandler::new(
        RacingStore::default(),
        FixedClock(now()),
        InMemoryIdempotencyStore::default(),
    )
}

impl EventStore for RacingStore {
    async fn append(
        &self,
        stream: &StreamId,
        expected_version: u32,
        events: &[NewEvent],
    ) -> Result<(), AppendError> {
        if self.armed.swap(false, Ordering::SeqCst) {
            let order_id = Uuid::new_v4();
            let mut rival = raw_event(
                order_id,
                expected_version + 1,
                &OrderEvent::OrderDrafted(drafted(order_id)),
            );
            rival.stream_id = stream.clone();
            if let Some((key, fingerprint)) = self.rival_receipt.lock().unwrap().clone() {
                rival.metadata.idempotency_key = Some(key);
                rival.metadata.command_fingerprint = fingerprint;
            }
            self.inner
                .append(stream, expected_version, &[rival])
                .await?;
        }
        self.inner.append(stream, expected_version, events).await
    }

    async fn read_stream(
        &self,
        stream: &StreamId,
        after: u32,
    ) -> Result<Vec<RecordedEvent>, ReadError> {
        self.inner.read_stream(stream, after).await
    }

    async fn read_stream_window(
        &self,
        stream: &StreamId,
        max_count: u32,
    ) -> Result<StreamWindow, ReadError> {
        self.inner.read_stream_window(stream, max_count).await
    }

    async fn read_all(&self, after: i64, max_count: u32) -> Result<Vec<RecordedEvent>, ReadError> {
        self.inner.read_all(after, max_count).await
    }

    async fn append_process_manager_events(
        &self,
        stream: &StreamId,
        expected_version: u32,
        events: &[NewEvent],
    ) -> Result<(), AppendError> {
        self.inner
            .append_process_manager_events(stream, expected_version, events)
            .await
    }

    async fn read_process_manager_stream(
        &self,
        stream: &StreamId,
        after: u32,
    ) -> Result<Vec<RecordedEvent>, ReadError> {
        self.inner.read_process_manager_stream(stream, after).await
    }
}

/// A test aggregate that records several events per decision, which no Order command does.
mod tally {
    use std::fmt;

    use kernel::codec::{decode_command, decode_payload, encode_command, encode_payload};
    use kernel::{
        Aggregate, CodecError, Command, CommandBody, DecisionContext, DomainError, EventCodec,
        EventPayload, StreamPrefix, UnexpectedEvent,
    };
    use serde::{Deserialize, Serialize};
    use uuid::Uuid;

    #[derive(Default)]
    pub(super) struct Tally {
        count: u32,
    }

    impl Tally {
        pub(super) fn count(&self) -> u32 {
            self.count
        }
    }

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    pub(super) struct Count {
        pub(super) tally_id: Uuid,
        pub(super) times: u32,
    }

    impl Command for Count {
        const COMMAND_TYPES: &'static [&'static str] = &["Count"];
        const TYPE_NAMESPACE: &'static str = "Tests.Tally";

        fn command_type(&self) -> &'static str {
            "Count"
        }

        fn aggregate_id(&self) -> Uuid {
            self.tally_id
        }

        fn decode(command_type: &str, payload: impl CommandBody) -> Result<Self, CodecError> {
            match command_type {
                "Count" => decode_command(command_type, payload),
                _ => Err(CodecError::UnknownCommandType {
                    command_type: command_type.to_owned(),
                }),
            }
        }

        fn encode(&self) -> Result<String, CodecError> {
            encode_command("Count", self)
        }
    }

    #[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
    pub(super) struct Counted {
        at: u32,
    }

    impl EventPayload for Counted {
        const EVENT_TYPE: &'static str = "Counted";
        const VERSION: u16 = 1;
    }

    impl EventCodec for Counted {
        const EVENT_TYPES: &'static [&'static str] = &[Self::EVENT_TYPE];

        fn event_type(&self) -> &'static str {
            Self::EVENT_TYPE
        }

        fn event_version(&self) -> u16 {
            Self::VERSION
        }

        fn encode(&self) -> Result<String, CodecError> {
            encode_payload(self)
        }

        fn decode(event_type: &str, version: u16, payload: &str) -> Result<Self, CodecError> {
            match (event_type, version) {
                (Self::EVENT_TYPE, Self::VERSION) => decode_payload(event_type, version, payload),
                _ => Err(CodecError::UnknownEventType {
                    event_type: event_type.to_owned(),
                }),
            }
        }

        fn current_version(event_type: &str) -> Option<u16> {
            (event_type == Self::EVENT_TYPE).then_some(Self::VERSION)
        }
    }

    #[derive(Debug)]
    pub(super) struct NoRule;

    impl fmt::Display for NoRule {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a tally has no rules")
        }
    }

    impl std::error::Error for NoRule {}

    impl DomainError for NoRule {
        fn code(&self) -> &'static str {
            "no_rule"
        }
    }

    impl Aggregate for Tally {
        const NAME: &'static str = "Tally";
        const STREAM_PREFIX: StreamPrefix = StreamPrefix::aggregate("tally");

        type Command = Count;
        type Event = Counted;
        type Error = NoRule;

        fn decide(&self, command: &Count, _: &DecisionContext) -> Result<Vec<Counted>, NoRule> {
            Ok((1..=command.times)
                .map(|step| Counted {
                    at: self.count + step,
                })
                .collect())
        }

        fn evolve(&mut self, event: &Counted) -> Result<(), UnexpectedEvent> {
            self.count = event.at;
            Ok(())
        }
    }
}
