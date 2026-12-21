//! The command handler over the in-memory store: what it appends, the metadata it stamps, and
//! how each failure surfaces.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use std::str::FromStr;
use std::sync::atomic::{AtomicBool, Ordering};

use application::{CommandContext, CommandHandler, HandleError};
use event_store_memory::InMemoryEventStore;
use kernel::{
    AppendError, Clock, DomainError, EventCodec, EventMetadata, EventStore, NewEvent, ReadError,
    RecordedEvent, StreamId, TenantId, Timestamp,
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

fn handler() -> CommandHandler<InMemoryEventStore, FixedClock> {
    CommandHandler::new(InMemoryEventStore::default(), FixedClock(now()))
}

fn context(tenant: TenantId) -> CommandContext {
    CommandContext {
        command_id: Uuid::new_v4(),
        correlation_id: Uuid::new_v4(),
        actor_id: Uuid::new_v4(),
        source: "Api".to_owned(),
        tenant,
    }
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

    let handled = handler
        .handle::<Order>(draft(order_id), &context)
        .await
        .unwrap();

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

    let handled = handler
        .handle::<Order>(draft(order_id), &context(tenant))
        .await
        .unwrap();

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
    let handler = CommandHandler::new(RacingStore::default(), FixedClock(now()));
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

    let handled = handler
        .handle::<tally::Tally>(
            tally::Count {
                tally_id: Uuid::new_v4(),
                times: 3,
            },
            &context,
        )
        .await
        .unwrap();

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
/// handler's own append arrives.
#[derive(Default)]
struct RacingStore {
    inner: InMemoryEventStore,
    armed: AtomicBool,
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

    async fn read_all(&self, after: i64, max_count: u32) -> Result<Vec<RecordedEvent>, ReadError> {
        self.inner.read_all(after, max_count).await
    }
}

/// A test aggregate that records several events per decision, which no Order command does.
mod tally {
    use std::fmt;

    use kernel::codec::{decode_command, decode_payload, encode_payload};
    use kernel::{
        Aggregate, CodecError, Command, DecisionContext, DomainError, EventCodec, EventPayload,
        StreamPrefix, UnexpectedEvent,
    };
    use serde::{Deserialize, Serialize};
    use uuid::Uuid;

    #[derive(Default)]
    pub(super) struct Tally {
        count: u32,
    }

    #[derive(Deserialize)]
    pub(super) struct Count {
        pub(super) tally_id: Uuid,
        pub(super) times: u32,
    }

    impl Command for Count {
        const COMMAND_TYPES: &'static [&'static str] = &["Count"];

        fn command_type(&self) -> &'static str {
            "Count"
        }

        fn aggregate_id(&self) -> Uuid {
            self.tally_id
        }

        fn decode(command_type: &str, payload: &str) -> Result<Self, CodecError> {
            match command_type {
                "Count" => decode_command(command_type, payload),
                _ => Err(CodecError::UnknownCommandType {
                    command_type: command_type.to_owned(),
                }),
            }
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
