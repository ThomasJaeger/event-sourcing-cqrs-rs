//! The table: the rows an append writes, the ones C# writes, and what the table refuses.

use std::collections::BTreeMap;

use aws_sdk_dynamodb::types::AttributeValue;
use dynamodb_testing::Item;
use event_store_dynamodb::{DynamoDbError, DynamoDbEventStore, provision};
use kernel::{
    AppendError, Clock as _, EventStore, ReadError, StreamId, StreamPrefix, SystemClock, TenantId,
};
use uuid::Uuid;

use super::given::{append, at, event, events, order, table, workflow};
use super::{fresh, unprovisioned};

fn text(value: impl Into<String>) -> AttributeValue {
    AttributeValue::S(value.into())
}

fn number(value: impl ToString) -> AttributeValue {
    AttributeValue::N(value.to_string())
}

/// The rows by their keys.
fn keyed(rows: Vec<Item>) -> BTreeMap<(String, String), Item> {
    rows.into_iter()
        .map(|mut row| {
            let partition = row.remove("pk").unwrap().as_s().unwrap().clone();
            let sort = row.remove("sk").unwrap().as_n().unwrap().clone();
            ((partition, sort), row)
        })
        .collect()
}

pub(super) async fn an_append_writes_the_rows_csharp_writes(url: String) {
    let connection = fresh(&url).await;
    let store = DynamoDbEventStore::new(connection.clone());
    let tenant = TenantId::new(Uuid::from_u128(0xabc)).unwrap();
    let stream = StreamId::new(StreamPrefix::aggregate("order"), tenant, Uuid::new_v4());
    let mut noted = event(&stream, 1);
    noted.event_version = 3;
    noted.payload = "{\"note\":\"caf\u{e9} \\u0026 <co>\",\"amount\":1.50}".to_owned();
    noted.metadata.source = "Caf\u{e9}".to_owned();
    let plain = event(&stream, 2);

    let before = SystemClock.now().as_datetime().timestamp_millis();
    store
        .append(&stream, 0, &[noted.clone(), plain.clone()])
        .await
        .unwrap();
    let after = SystemClock.now().as_datetime().timestamp_millis();

    let mut rows = keyed(table(connection.settings()).rows().await);
    // The counter, and three rows for each event.
    assert_eq!(rows.len(), 7, "{rows:?}");
    let mut row = |partition: &str, sort: &str| {
        rows.remove(&(partition.to_owned(), sort.to_owned()))
            .unwrap()
    };
    let expected = Item::from([
        ("stream_id".to_owned(), text(stream.as_str())),
        ("version".to_owned(), number(1)),
        ("event_id".to_owned(), text(noted.event_id.to_string())),
        ("event_type".to_owned(), text("OrderNoted")),
        ("event_version".to_owned(), number(3)),
        // System.Text.Json's escapes, and its member order in the metadata.
        (
            "payload".to_owned(),
            text(r#"{"note":"caf\u00E9 \u0026 \u003Cco\u003E","amount":1.50}"#),
        ),
        (
            "metadata".to_owned(),
            text(format!(
                r#"{{"event_id":"{}","correlation_id":"{}","causation_id":"{}","actor_id":"{}","source":"Caf\u00E9","occurred_utc":"2026-03-14T09:30:05.25Z","tenant_id":"{}","idempotency_key":null}}"#,
                noted.event_id,
                noted.metadata.correlation_id,
                noted.metadata.causation_id,
                noted.metadata.actor_id,
                tenant.as_uuid(),
            )),
        ),
        (
            "occurred_utc".to_owned(),
            text("2026-03-14T09:30:05.2500000Z"),
        ),
        ("position".to_owned(), number(1)),
        ("type_name".to_owned(), text("OrderNoted")),
        (
            "tenant".to_owned(),
            text(tenant.as_uuid().simple().to_string()),
        ),
    ]);
    assert_eq!(row(stream.as_str(), "1"), expected);
    let mut logged = row("$log", "1");
    let enqueued = logged.remove("enqueued_utc").unwrap();
    let enqueued: i64 = enqueued.as_n().unwrap().parse().unwrap();
    assert!((before..=after).contains(&enqueued), "{enqueued}");
    assert_eq!(logged, expected);
    assert_eq!(row(stream.as_str(), "2")["position"], number(2));
    assert_eq!(row("$log", "2")["version"], number(2));
    assert!(row(&format!("$eid#{}", noted.event_id), "0").is_empty());
    assert!(row(&format!("$eid#{}", plain.event_id), "0").is_empty());
    assert_eq!(
        row("$counter", "0"),
        Item::from([
            ("current".to_owned(), number(2)),
            ("last_aggregate".to_owned(), number(2)),
        ])
    );
}

pub(super) async fn a_workflows_append_moves_the_counter_and_not_the_last_aggregate(url: String) {
    let connection = fresh(&url).await;
    let store = DynamoDbEventStore::new(connection.clone());
    let table = table(connection.settings());
    let counter = async || {
        let rows = keyed(table.rows().await);
        let row = &rows[&("$counter".to_owned(), "0".to_owned())];
        (row["current"].clone(), row.get("last_aggregate").cloned())
    };

    append(&store, &workflow(), 0, 3).await;
    assert_eq!(counter().await, (number(3), None));
    append(&store, &order(), 0, 1).await;
    assert_eq!(counter().await, (number(4), Some(number(4))));
    append(&store, &workflow(), 0, 2).await;
    assert_eq!(counter().await, (number(6), Some(number(4))));
}

pub(super) async fn a_table_is_made_once_however_many_hosts_make_it(url: String) {
    let connection = unprovisioned(&url).await;
    let hosts: Vec<_> = (0..8)
        .map(|_| {
            let connection = connection.clone();
            tokio::spawn(async move { provision(&connection).await })
        })
        .collect();
    for host in hosts {
        host.await.unwrap().unwrap();
    }
    let store = DynamoDbEventStore::new(connection.clone());
    append(&store, &order(), 0, 2).await;

    // A host that starts later leaves the counter where it stands.
    provision(&connection).await.unwrap();
    append(&store, &order(), 0, 1).await;
    let log = store.read_all(0, 10).await.unwrap();
    let positions: Vec<_> = log.iter().map(|event| event.global_position).collect();
    assert_eq!(positions, [1, 2, 3]);

    let described = table(connection.settings()).describe().await;
    let stream = described.stream_specification.unwrap();
    assert!(stream.stream_enabled);
    assert_eq!(stream.stream_view_type.unwrap().as_str(), "KEYS_ONLY");
    let billing = described
        .billing_mode_summary
        .unwrap()
        .billing_mode
        .unwrap();
    assert_eq!(billing.as_str(), "PAY_PER_REQUEST");
    let key: Vec<_> = described
        .key_schema
        .unwrap()
        .into_iter()
        .map(|part| (part.attribute_name, part.key_type.as_str().to_owned()))
        .collect();
    assert_eq!(
        key,
        [("pk", "HASH"), ("sk", "RANGE")].map(|(name, of)| (name.to_owned(), of.to_owned()))
    );
}

fn dynamodb_error(error: Box<dyn std::error::Error + Send + Sync>) -> DynamoDbError {
    *error.downcast().unwrap()
}

pub(super) async fn a_table_that_was_never_made_is_named(url: String) {
    let connection = unprovisioned(&url).await;
    let store = DynamoDbEventStore::new(connection);
    let stream = order();

    let Err(AppendError::Storage(error)) = store.append(&stream, 0, &[event(&stream, 1)]).await
    else {
        panic!("an append without a table was not refused")
    };
    match dynamodb_error(error) {
        DynamoDbError::Refused { code, .. } => assert_eq!(code, "ResourceNotFoundException"),
        other => panic!("{other:?}"),
    }
    for read in [
        store.read_all(0, 10).await,
        store.read_stream(&stream, 0).await,
    ] {
        assert!(matches!(read, Err(ReadError::Storage(_))), "{read:?}");
    }
}

pub(super) async fn a_table_without_its_counter_is_named(url: String) {
    let connection = fresh(&url).await;
    table(connection.settings()).take("$counter", 0).await;
    let store = DynamoDbEventStore::new(connection.clone());
    let stream = order();

    let Err(AppendError::Storage(error)) = store.append(&stream, 0, &[event(&stream, 1)]).await
    else {
        panic!("an append without a counter was not refused")
    };
    let error = dynamodb_error(error);
    assert!(
        matches!(error, DynamoDbError::CounterMissing { .. }),
        "{error:?}"
    );
    assert!(
        error.to_string().contains(connection.settings().table()),
        "{error}"
    );
}

pub(super) async fn thirty_three_events_are_the_most_one_append_takes(url: String) {
    let store = DynamoDbEventStore::new(fresh(&url).await);
    let stream = order();

    let Err(AppendError::Storage(error)) = store.append(&stream, 0, &events(&stream, 1, 34)).await
    else {
        panic!("34 events were not refused")
    };
    assert!(
        matches!(
            dynamodb_error(error),
            DynamoDbError::AppendTooLarge {
                events: 34,
                items: 103
            }
        ),
        "34 events"
    );
    assert!(store.read_all(0, 10).await.unwrap().is_empty());

    append(&store, &stream, 0, 33).await;
    append(&store, &stream, 33, 33).await;
    let read = store.read_stream(&stream, 0).await.unwrap();
    assert!(read.iter().map(|event| event.stream_version).eq(1..=66));
}

pub(super) async fn an_event_too_large_for_a_row_is_refused_and_not_repeated(url: String) {
    let store = DynamoDbEventStore::new(fresh(&url).await);
    let stream = order();
    let mut large = event(&stream, 1);
    // DynamoDB's limit is 400 KB for a row.
    large.payload = format!(r#"{{"note":"{}"}}"#, "hunter2".repeat(70_000));

    let Err(AppendError::Storage(error)) = store.append(&stream, 0, &[large]).await else {
        panic!("a row of 490 KB was not refused")
    };
    let error = dynamodb_error(error);
    let said = format!("{error} {error:?}");
    assert!(
        matches!(error, DynamoDbError::Refused { .. }),
        "{said:.200}"
    );
    assert!(
        !said.contains("hunter2") && said.len() < 1_000,
        "{said:.200}"
    );
}

// KurrentDB takes a batch sent again for the one it has. Here the version is taken, as it is on
// the relational stores, though the ids are taken too.
pub(super) async fn an_append_sent_again_is_a_conflict(url: String) {
    let store = DynamoDbEventStore::new(fresh(&url).await);
    let stream = order();
    let batch = events(&stream, 1, 2);
    store.append(&stream, 0, &batch).await.unwrap();

    let again = store.append(&stream, 0, &batch).await;

    assert!(
        matches!(
            again,
            Err(AppendError::Concurrency {
                expected_version: 0,
                ..
            })
        ),
        "{again:?}"
    );
    assert_eq!(store.read_stream(&stream, 0).await.unwrap().len(), 2);
}

pub(super) async fn a_row_that_does_not_read_is_named_by_its_position(url: String) {
    let connection = fresh(&url).await;
    let store = DynamoDbEventStore::new(connection.clone());
    let table = table(connection.settings());
    let stream = order();
    append(&store, &stream, 0, 2).await;
    let whole = [
        table.take(stream.as_str(), 2).await,
        table.take("$log", 2).await,
    ];

    for (attribute, value, reason) in [
        ("metadata", Some(text("{}")), "metadata does not read"),
        ("metadata", None, "metadata is missing"),
        ("stream_id", Some(text("nobody")), "nobody"),
        ("event_id", Some(text("x")), "event_id is missing or"),
        ("version", Some(text("2")), "version is missing or"),
        ("event_version", Some(number(70_000)), "event_version is"),
        ("occurred_utc", Some(text("today")), "occurred_utc is"),
        ("payload", Some(number(1)), "payload is missing or"),
        ("event_type", None, "event_type is missing or"),
    ] {
        for row in &whole {
            let mut row = row.clone();
            match &value {
                Some(value) => row.insert(attribute.to_owned(), value.clone()),
                None => row.remove(attribute),
            };
            table.put(row).await;
        }
        for read in [
            store.read_stream(&stream, 0).await,
            store.read_all(1, 10).await,
        ] {
            match read {
                Err(ReadError::MalformedRow {
                    global_position: 2,
                    reason: said,
                }) => assert!(said.contains(reason), "{attribute}: {said}"),
                other => panic!("{attribute}: {other:?}"),
            }
        }
        // Past the window it is counted and never read.
        let window = store.read_stream_window(&stream, 1).await.unwrap();
        assert!(window.events.len() == 1 && window.has_more, "{window:?}");
    }

    // The instant C# writes has more digits than PostgreSQL keeps.
    for mut row in whole {
        row.insert(
            "occurred_utc".to_owned(),
            text("2026-03-14T09:30:05.1234567Z"),
        );
        table.put(row).await;
    }
    let read = store.read_stream(&stream, 1).await.unwrap();
    assert_eq!(read[0].occurred_utc, at("2026-03-14T09:30:05.1234567Z"));
}

/// A history read by window shows every row the partition holds, as the relational stores do, so a
/// stream that starts below version one is a broken history and never an empty one.
pub(super) async fn a_window_starts_at_the_first_row_whatever_its_version(url: String) {
    let connection = fresh(&url).await;
    let store = DynamoDbEventStore::new(connection.clone());
    let table = table(connection.settings());
    let stream = order();
    append(&store, &stream, 0, 1).await;
    let first = table.take(stream.as_str(), 1).await;
    for version in [0, -1] {
        let mut row = first.clone();
        row.insert("sk".to_owned(), number(version));
        table.put(row).await;

        let window = store.read_stream_window(&stream, 5).await.unwrap();
        assert!(
            window.events.len() == 1 && !window.has_more,
            "{version}: {window:?}"
        );
        // An aggregate is loaded from version one, and has none.
        assert!(store.read_stream(&stream, 0).await.unwrap().is_empty());
        table.take(stream.as_str(), version).await;
    }
}
