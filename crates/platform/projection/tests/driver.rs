//! The driver and the in-memory store, over a tally: each `Ticked` event adds its amount to one
//! counter's total, a write that is not idempotent on its own. Only the checkpoint keeps a
//! redelivered tick from counting twice, so these tests see the rule or its absence directly.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use std::collections::BTreeMap;
use std::num::NonZeroU32;

use event_store_memory::InMemoryEventStore;
use kernel::{
    CodecError, EventMetadata, EventStore, NewEvent, StreamId, StreamPrefix, TenantId, Timestamp,
};
use projection::columns::{self, ColumnError};
use projection::{
    Applied, CatchUpError, CaughtUp, Delivered, Delivery, DeliveryError, InMemoryProjectionStore,
    Notification, ProjectedEvent, Projection, ProjectionStore, Row, Rows, StoredEvent, Tables,
    catch_up, deliver,
};
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::Value;
use uuid::Uuid;

const COUNTER: StreamPrefix = StreamPrefix::aggregate("counter");

#[derive(Debug, Deserialize)]
struct Ticked {
    counter_id: Uuid,
    amount: String,
}

#[derive(Debug)]
enum TallyEvent {
    Ticked(Ticked),
}

impl ProjectedEvent for TallyEvent {
    const EVENT_TYPES: &'static [&'static str] = &["Ticked"];

    fn current_version(event_type: &str) -> Option<u16> {
        (event_type == "Ticked").then_some(1)
    }

    fn from_event(event_type: &str, version: u16, payload: &str) -> Result<Self, CodecError> {
        match (event_type, version) {
            ("Ticked", 1) => serde_json::from_str(payload)
                .map(Self::Ticked)
                .map_err(|source| CodecError::MalformedPayload {
                    event_type: event_type.to_owned(),
                    version,
                    source,
                }),
            ("Ticked", _) => Err(CodecError::UnknownSchemaVersion {
                event_type: event_type.to_owned(),
                version,
            }),
            _ => Err(CodecError::UnknownEventType {
                event_type: event_type.to_owned(),
            }),
        }
    }

    fn event_type(&self) -> &'static str {
        "Ticked"
    }
}

#[derive(Debug, PartialEq)]
struct Add {
    counter_id: Uuid,
    amount: Decimal,
}

struct Tally;

impl Projection for Tally {
    const NAME: &'static str = "tally";
    type Event = TallyEvent;
    type Change = Add;

    fn project(event: TallyEvent, _delivery: &Delivery) -> Add {
        let TallyEvent::Ticked(ticked) = event;
        Add {
            counter_id: ticked.counter_id,
            amount: ticked.amount.parse().unwrap(),
        }
    }
}

#[derive(Default)]
struct Totals(BTreeMap<(Uuid, Uuid), Decimal>);

impl Tables for Totals {
    type Change = Add;

    fn write(
        &mut self,
        tenant: TenantId,
        change: &Add,
    ) -> Result<Option<Notification>, ColumnError> {
        let key = (tenant.as_uuid(), change.counter_id);
        let total = self.0.get(&key).copied().unwrap_or_default() + change.amount;
        let stored = columns::numeric_18_4(total)?;
        self.0.insert(key, stored);
        Ok(Some(Notification {
            resource_id: change.counter_id.to_string(),
            event_name: "Ticked",
        }))
    }

    fn rows(&self) -> Rows {
        let rows = self
            .0
            .iter()
            .map(|((tenant, counter), total)| {
                let mut row = Row::new();
                row.insert("tenant_id".to_owned(), columns::uuid_text(*tenant));
                row.insert("counter_id".to_owned(), columns::uuid_text(*counter));
                row.insert("total".to_owned(), columns::numeric_text(*total));
                row
            })
            .collect();
        Rows::from([("tallies".to_owned(), rows)])
    }
}

type Store = InMemoryProjectionStore<Tally, Totals>;

fn counter() -> Uuid {
    Uuid::from_u128(0x5c0f)
}

fn at(text: &str) -> Timestamp {
    Timestamp::parse(text).unwrap()
}

fn tick(amount: &str) -> String {
    format!(r#"{{"counter_id":"{}","amount":"{amount}"}}"#, counter())
}

fn stored<'a>(position: i64, event_type: &'a str, payload: &'a str) -> StoredEvent<'a> {
    StoredEvent {
        delivery: Delivery {
            global_position: position,
            tenant: TenantId::DEFAULT,
            occurred_utc: at("2026-03-14T10:00:00Z"),
        },
        event_type,
        event_version: 1,
        payload,
    }
}

async fn totals(store: &Store) -> Vec<String> {
    store.rows().await.unwrap()["tallies"]
        .iter()
        .map(|row| row["total"].as_str().unwrap().to_owned())
        .collect()
}

#[tokio::test]
async fn an_event_the_projection_does_not_handle_writes_nothing_and_moves_no_checkpoint() {
    let store = Store::new();
    let delivered = deliver::<Tally, _>(&store, stored(1, "Ignored", "{}"))
        .await
        .unwrap();
    assert_eq!(delivered, Delivered::Unhandled);
    assert_eq!(store.checkpoint().await.unwrap(), None);
    assert!(totals(&store).await.is_empty());
}

#[tokio::test]
async fn a_handled_event_is_written_and_moves_the_checkpoint_to_its_position() {
    let store = Store::new();
    let payload = tick("1.5");
    let delivered = deliver::<Tally, _>(&store, stored(4, "Ticked", &payload))
        .await
        .unwrap();
    assert_eq!(
        delivered,
        Delivered::Handled(Applied::Written {
            notification: Some(Notification {
                resource_id: counter().to_string(),
                event_name: "Ticked",
            })
        })
    );
    assert_eq!(store.checkpoint().await.unwrap(), Some(4));
    assert_eq!(totals(&store).await, ["1.5000"]);
}

#[tokio::test]
async fn a_redelivered_event_is_not_applied_twice() {
    let store = Store::new();
    let payload = tick("1.5");
    deliver::<Tally, _>(&store, stored(4, "Ticked", &payload))
        .await
        .unwrap();
    let again = deliver::<Tally, _>(&store, stored(4, "Ticked", &payload))
        .await
        .unwrap();
    assert_eq!(again, Delivered::Handled(Applied::AtOrBelowCheckpoint));
    assert_eq!(totals(&store).await, ["1.5000"]);
}

#[tokio::test]
async fn an_event_below_the_checkpoint_is_not_applied() {
    let store = Store::new();
    let first = tick("1.5");
    let late = tick("2");
    deliver::<Tally, _>(&store, stored(7, "Ticked", &first))
        .await
        .unwrap();
    let delivered = deliver::<Tally, _>(&store, stored(5, "Ticked", &late))
        .await
        .unwrap();
    assert_eq!(delivered, Delivered::Handled(Applied::AtOrBelowCheckpoint));
    assert_eq!(store.checkpoint().await.unwrap(), Some(7));
    assert_eq!(totals(&store).await, ["1.5000"]);
}

#[tokio::test]
async fn an_event_at_position_zero_is_never_applied() {
    // A fresh checkpoint reads as zero, as in C#, and positions start at one.
    let store = Store::new();
    let payload = tick("1");
    let delivered = deliver::<Tally, _>(&store, stored(0, "Ticked", &payload))
        .await
        .unwrap();
    assert_eq!(delivered, Delivered::Handled(Applied::AtOrBelowCheckpoint));
    assert_eq!(store.checkpoint().await.unwrap(), None);
}

#[tokio::test]
async fn a_handled_event_that_cannot_be_read_names_the_projection_its_position_and_its_type() {
    let store = Store::new();
    let error = deliver::<Tally, _>(&store, stored(3, "Ticked", r#"{"counter_id":7}"#))
        .await
        .unwrap_err();
    assert!(matches!(
        &error,
        DeliveryError::Unreadable { projection: "tally", position: 3, event_type, .. }
            if event_type == "Ticked"
    ));
    assert_eq!(
        error.to_string(),
        "projection tally cannot read the Ticked at position 3"
    );
    assert_eq!(store.checkpoint().await.unwrap(), None);
}

#[tokio::test]
async fn a_change_a_column_refuses_keeps_neither_the_change_nor_the_checkpoint() {
    let store = Store::new();
    let first = tick("99999999999999");
    let overflowing = tick("1");
    deliver::<Tally, _>(&store, stored(1, "Ticked", &first))
        .await
        .unwrap();
    let error = deliver::<Tally, _>(&store, stored(2, "Ticked", &overflowing))
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        DeliveryError::Store {
            projection: "tally",
            position: 2,
            ..
        }
    ));
    assert_eq!(store.checkpoint().await.unwrap(), Some(1));
    assert_eq!(totals(&store).await, ["99999999999999.0000"]);
}

fn ticked(stream: &StreamId, version: u32, event_type: &str, payload: String) -> NewEvent {
    let event_id = Uuid::new_v4();
    let occurred_utc = at("2026-03-14T10:00:00Z");
    NewEvent {
        stream_id: stream.clone(),
        stream_version: version,
        event_id,
        event_type: event_type.to_owned(),
        event_version: 1,
        payload,
        metadata: EventMetadata {
            event_id,
            correlation_id: event_id,
            causation_id: event_id,
            actor_id: Uuid::from_u128(9),
            source: "tests".to_owned(),
            occurred_utc,
            tenant: TenantId::DEFAULT,
            idempotency_key: None,
            command_fingerprint: None,
        },
        occurred_utc,
    }
}

/// A log of five events: ticks of 1, 2 and 3, an unrelated event between them, and one at the end.
async fn log() -> InMemoryEventStore {
    let events = InMemoryEventStore::default();
    let stream = StreamId::new(COUNTER, TenantId::DEFAULT, counter());
    let batch = [
        ticked(&stream, 1, "Ticked", tick("1")),
        ticked(&stream, 2, "Ignored", "{}".to_owned()),
        ticked(&stream, 3, "Ticked", tick("2")),
        ticked(&stream, 4, "Ticked", tick("3")),
        ticked(&stream, 5, "Ignored", "{}".to_owned()),
    ];
    events.append(&stream, 0, &batch).await.unwrap();
    events
}

fn batches_of(size: u32) -> NonZeroU32 {
    NonZeroU32::new(size).unwrap()
}

#[tokio::test]
async fn catching_up_reads_the_whole_log_in_batches_and_writes_each_handled_event_once() {
    let events = log().await;
    let store = Store::new();
    let caught_up = catch_up::<Tally, _, _>(&store, &events, batches_of(2))
        .await
        .unwrap();
    assert_eq!(
        caught_up,
        CaughtUp {
            position: 5,
            written: 3
        }
    );
    assert_eq!(totals(&store).await, ["6.0000"]);
    // The unhandled event at the end is read but leaves the checkpoint on the last tick.
    assert_eq!(store.checkpoint().await.unwrap(), Some(4));
}

#[tokio::test]
async fn catching_up_again_resumes_after_the_checkpoint() {
    let events = log().await;
    let store = Store::new();
    catch_up::<Tally, _, _>(&store, &events, batches_of(10))
        .await
        .unwrap();
    let again = catch_up::<Tally, _, _>(&store, &events, batches_of(10))
        .await
        .unwrap();
    assert_eq!(
        again,
        CaughtUp {
            position: 5,
            written: 0
        }
    );
    assert_eq!(totals(&store).await, ["6.0000"]);
}

#[tokio::test]
async fn catching_up_an_empty_log_reports_the_checkpoint_it_started_from() {
    let store = Store::new();
    let caught_up = catch_up::<Tally, _, _>(&store, &InMemoryEventStore::default(), batches_of(10))
        .await
        .unwrap();
    assert_eq!(
        caught_up,
        CaughtUp {
            position: 0,
            written: 0
        }
    );
}

#[tokio::test]
async fn a_failed_delivery_stops_the_catch_up_where_it_failed() {
    let events = InMemoryEventStore::default();
    let stream = StreamId::new(COUNTER, TenantId::DEFAULT, counter());
    let batch = [
        ticked(&stream, 1, "Ticked", tick("99999999999999")),
        ticked(&stream, 2, "Ticked", tick("1")),
        ticked(&stream, 3, "Ticked", tick("1")),
    ];
    events.append(&stream, 0, &batch).await.unwrap();
    let store = Store::new();
    let error = catch_up::<Tally, _, _>(&store, &events, batches_of(10))
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        CatchUpError::Delivery(DeliveryError::Store { position: 2, .. })
    ));
    assert_eq!(store.checkpoint().await.unwrap(), Some(1));
}

#[test]
fn rows_carry_text_a_reader_of_the_table_sees() {
    let mut totals = Totals::default();
    totals
        .write(
            TenantId::DEFAULT,
            &Add {
                counter_id: counter(),
                amount: "2.5".parse().unwrap(),
            },
        )
        .unwrap();
    let rows = totals.rows();
    assert_eq!(
        Value::Array(rows["tallies"].iter().cloned().map(Value::Object).collect()),
        serde_json::json!([{
            "tenant_id": "00000000-0000-0000-0000-000000000001",
            "counter_id": "00000000-0000-0000-0000-000000005c0f",
            "total": "2.5000"
        }])
    );
}
