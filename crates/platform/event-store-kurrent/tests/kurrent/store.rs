//! The event store beyond the shared contract: the records it writes, the records C# writes, and
//! what KurrentDB makes of an event id it has seen.

use event_store_kurrent::KurrentEventStore;
use kernel::{AppendError, EventStore, NewEvent, ReadError, TenantId};
use kurrentdb::{AppendToStreamOptions, Client, EventData, ReadStreamOptions, StreamState};
use serde_json::json;
use tokio::io::AsyncReadExt;
use uuid::Uuid;

use super::{at, connect, event, events, order, workflow};

/// The KurrentDB client itself, to see and write records as they are.
pub(super) fn raw(node: &str) -> Client {
    Client::new(node.parse().unwrap()).unwrap()
}

/// Writes one record to a new stream as something other than this adapter would, and returns the
/// position it got.
pub(super) async fn write_raw(node: &str, stream: &str, record: EventData) -> i64 {
    let new = AppendToStreamOptions::default().stream_state(StreamState::NoStream);
    let written = raw(node).append_to_stream(stream, &new, record).await;
    written.unwrap().position.commit.try_into().unwrap()
}

pub(super) async fn an_event_is_the_record_csharp_writes(node: String) {
    let stream = order();
    let mut noted = event(&stream, 1);
    noted.event_version = 3;
    noted.payload = "{\"note\":\"caf\u{e9} \\u0026 <co>\",\"amount\":1.50}".to_owned();
    noted.metadata.source = "Caf\u{e9}".to_owned();
    let store = KurrentEventStore::new(connect(&node));

    store
        .append(&stream, 0, std::slice::from_ref(&noted))
        .await
        .unwrap();

    let mut read = raw(&node)
        .read_stream(stream.as_str(), &ReadStreamOptions::default())
        .await
        .unwrap();
    let written = read.next().await.unwrap().unwrap();
    let record = written.get_original_event();
    assert_eq!(record.stream_id(), stream.as_str());
    assert_eq!(record.id, noted.event_id);
    assert_eq!(record.event_type, "OrderNoted");
    assert_eq!(record.revision, 0);
    assert!(record.is_json);
    // System.Text.Json's escapes, and its member order in the metadata slot.
    assert_eq!(
        std::str::from_utf8(&record.data).unwrap(),
        r#"{"note":"caf\u00E9 \u0026 \u003Cco\u003E","amount":1.50}"#
    );
    assert_eq!(
        std::str::from_utf8(&record.custom_metadata).unwrap(),
        format!(
            r#"{{"event_version":3,"occurred_utc":"2026-03-14T09:30:05.25Z","metadata":{{"event_id":"{}","correlation_id":"{}","causation_id":"{}","actor_id":"{}","source":"Caf\u00E9","occurred_utc":"2026-03-14T09:30:05.25Z","tenant_id":"{}","idempotency_key":null}}}}"#,
            noted.event_id,
            noted.metadata.correlation_id,
            noted.metadata.causation_id,
            noted.metadata.actor_id,
            TenantId::DEFAULT.as_uuid(),
        )
    );
}

pub(super) async fn a_record_without_a_tenant_belongs_to_the_default_one(node: String) {
    let stream = order();
    let id = Uuid::new_v4();
    let slot = json!({
        "event_version": 2,
        "occurred_utc": "2026-03-14T09:30:05.1234567Z",
        "metadata": {
            "event_id": id,
            "correlation_id": Uuid::from_u128(1),
            "causation_id": Uuid::from_u128(2),
            "actor_id": Uuid::from_u128(3),
            "source": "Api",
            "occurred_utc": "2026-03-14T09:30:04Z",
            "idempotency_key": null,
        },
    });
    let record = EventData::json("OrderNoted", &json!({ "note": 1 }))
        .unwrap()
        .id(id)
        .metadata_as_json(&slot)
        .unwrap();
    let position = write_raw(&node, stream.as_str(), record).await;

    let store = KurrentEventStore::new(connect(&node));
    let read = store.read_stream(&stream, 0).await.unwrap();

    let [read] = read.as_slice() else {
        panic!("{read:?}")
    };
    assert_eq!(read.global_position, position);
    assert_eq!(read.stream_id, stream);
    assert_eq!(read.stream_version, 1);
    assert_eq!(read.event_id, id);
    assert_eq!(read.event_type, "OrderNoted");
    assert_eq!(read.event_version, 2);
    assert_eq!(read.payload, r#"{"note":1}"#);
    assert_eq!(read.metadata.tenant, TenantId::DEFAULT);
    // The event's time is the record's own, as C# reads it, and not its metadata's.
    assert_eq!(read.occurred_utc, at("2026-03-14T09:30:05.1234567Z"));
    assert_eq!(read.metadata.occurred_utc, at("2026-03-14T09:30:04Z"));
}

pub(super) async fn a_record_that_does_not_read_is_named_by_its_position(node: String) {
    let stream = order();
    let record = EventData::json("OrderNoted", &json!({}))
        .unwrap()
        .metadata_as_json(&json!({ "event_version": 1 }))
        .unwrap();
    let position = write_raw(&node, stream.as_str(), record).await;
    let store = KurrentEventStore::new(connect(&node));

    for read in [
        store.read_stream(&stream, 0).await,
        store.read_all(0, 10).await,
    ] {
        match read {
            Err(ReadError::MalformedRow {
                global_position,
                reason,
            }) => {
                assert_eq!(global_position, position);
                assert!(reason.contains("occurred_utc"), "{reason}");
            }
            other => panic!("{other:?}"),
        }
    }
    // Past the window it is counted and never read.
    let window = store.read_stream_window(&stream, 0).await.unwrap();
    assert!(window.events.is_empty() && window.has_more, "{window:?}");
}

// A client that lost the answer to an append sends it again, and KurrentDB answers as it did the
// first time. The relational stores refuse the second one as stale.
pub(super) async fn an_append_sent_again_is_stored_once(node: String) {
    let store = KurrentEventStore::new(connect(&node));
    let stream = order();
    let batch = events(&stream, 2);

    store.append(&stream, 0, &batch).await.unwrap();
    store.append(&stream, 0, &batch).await.unwrap();

    assert_eq!(store.read_stream(&stream, 0).await.unwrap().len(), 2);

    // The same expected version with other events is a conflict, as everywhere.
    let raced = store.append(&stream, 0, &events(&stream, 2)).await;
    assert!(
        matches!(raced, Err(AppendError::Concurrency { .. })),
        "{raced:?}"
    );
}

pub(super) async fn an_event_id_on_two_streams_is_stored_on_both(node: String) {
    let store = KurrentEventStore::new(connect(&node));
    let (first, second, process) = (order(), order(), workflow());
    let original = event(&first, 1);
    store
        .append(&first, 0, std::slice::from_ref(&original))
        .await
        .unwrap();

    for stream in [&second, &process] {
        let mut repeat = event(stream, 1);
        repeat.event_id = original.event_id;
        repeat.metadata.event_id = original.event_id;
        if stream.is_process_manager() {
            store
                .append_process_manager_events(stream, 0, &[repeat])
                .await
                .unwrap();
        } else {
            store.append(stream, 0, &[repeat]).await.unwrap();
        }
    }

    let log = store.read_all(0, 10).await.unwrap();
    let written: Vec<_> = log.iter().map(|event| event.event_id).collect();
    assert_eq!(written, [original.event_id, original.event_id]);
}

// C# records that every event of one append shares a position. If it were so, a reader stopped in
// the middle of an append would skip the rest of it.
pub(super) async fn the_log_is_read_on_from_every_event_of_one_append(node: String) {
    let store = KurrentEventStore::new(connect(&node));
    let (first, second) = (order(), order());
    store.append(&first, 0, &events(&first, 5)).await.unwrap();
    store.append(&second, 0, &events(&second, 2)).await.unwrap();

    let log = store.read_all(0, 100).await.unwrap();

    assert_eq!(log.len(), 7);
    for (index, event) in log.iter().enumerate() {
        let rest = store.read_all(event.global_position, 100).await.unwrap();
        assert_eq!(rest, log[index + 1..], "after event {index}");
        let next = store.read_all(event.global_position, 1).await.unwrap();
        assert_eq!(
            next,
            log[index + 1..].iter().take(1).cloned().collect::<Vec<_>>()
        );
    }
}

pub(super) async fn appends_side_by_side_keep_one_order(node: String) {
    let connection = connect(&node);
    let appending: Vec<_> = (0..24)
        .map(|_| {
            let store = KurrentEventStore::new(connection.clone());
            tokio::spawn(async move {
                let stream = order();
                store.append(&stream, 0, &events(&stream, 3)).await.unwrap();
            })
        })
        .collect();
    for append in appending {
        append.await.unwrap();
    }

    let store = KurrentEventStore::new(connection);
    let whole = store.read_all(0, 1_000).await.unwrap();
    assert_eq!(whole.len(), 72);
    assert!(
        whole
            .windows(2)
            .all(|pair| pair[0].global_position < pair[1].global_position)
    );
    let mut paged = Vec::new();
    while let Some(after) = Some(
        paged
            .last()
            .map_or(0, |event: &kernel::RecordedEvent| event.global_position),
    ) {
        let page = store.read_all(after, 7).await.unwrap();
        if page.is_empty() {
            break;
        }
        paged.extend(page);
    }
    assert_eq!(paged, whole);
}

/// Passes a node's connections on, and closes each once `allowed` more bytes came back over it.
async fn cutting_off_after(node: &str, allowed: usize) -> String {
    let served = node_address(node).to_owned();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let (client, _) = listener.accept().await.unwrap();
            let node = tokio::net::TcpStream::connect(&served).await.unwrap();
            tokio::spawn(async move {
                let (mut asking, mut asked) = client.into_split();
                let (answering, mut answered) = node.into_split();
                let mut answering = answering.take(allowed as u64);
                // Whichever side ends first ends both.
                tokio::select! {
                    _ = tokio::io::copy(&mut asking, &mut answered) => {}
                    _ = tokio::io::copy(&mut answering, &mut asked) => {}
                }
            });
        }
    });
    node.replace(node_address(node), &address.to_string())
}

fn node_address(node: &str) -> &str {
    let rest = node.split_once("://").unwrap().1;
    rest.split(['/', '?']).next().unwrap()
}

// Whoever takes the first half of a history for the whole of it decides on a state that never was.
pub(super) async fn a_read_cut_short_never_passes_for_a_whole_history(node: String) {
    let stream = order();
    let store = KurrentEventStore::new(connect(&node));
    for batch in 0..4 {
        let events: Vec<_> = (1..=4)
            .map(|version| NewEvent {
                payload: format!(r#"{{"note":"{}"}}"#, "x".repeat(200_000)),
                ..event(&stream, batch * 4 + version)
            })
            .collect();
        store.append(&stream, batch * 4, &events).await.unwrap();
    }

    let whole = KurrentEventStore::new(connect(&cutting_off_after(&node, usize::MAX).await));
    assert_eq!(whole.read_stream(&stream, 0).await.unwrap().len(), 16);
    let cut = cutting_off_after(&node, 1_500_000).await;
    for read in [
        KurrentEventStore::new(connect(&cut))
            .read_stream(&stream, 0)
            .await,
        KurrentEventStore::new(connect(&cut)).read_all(0, 16).await,
    ] {
        assert!(
            matches!(read, Err(ReadError::Storage(_))),
            "{:?}",
            read.map(|events| events.len())
        );
    }
}
