//! Reading a stream and the log, whole and while an append settles.

use std::time::Duration;

use event_store_dynamodb::{DynamoDbError, DynamoDbEventStore};
use kernel::{EventStore, ReadError, error_chain};

use super::fresh;
use super::given::{append, event, events, order, table, workflow};

fn positions(log: &[kernel::RecordedEvent]) -> Vec<i64> {
    log.iter().map(|event| event.global_position).collect()
}

pub(super) async fn a_history_larger_than_one_answer_is_read_whole(url: String) {
    let store = DynamoDbEventStore::new(fresh(&url).await);
    let stream = order();
    // DynamoDB answers a megabyte at a time.
    for version in 1..=5 {
        let mut large = event(&stream, version);
        large.payload = format!(r#"{{"note":"{}"}}"#, "x".repeat(300_000));
        store.append(&stream, version - 1, &[large]).await.unwrap();
    }

    let read = store.read_stream(&stream, 0).await.unwrap();
    assert!(read.iter().map(|event| event.stream_version).eq(1..=5));
    assert_eq!(store.read_all(0, 100).await.unwrap(), read);
    assert_eq!(store.read_stream(&stream, 1).await.unwrap(), read[1..]);
    let window = store.read_stream_window(&stream, 4).await.unwrap();
    assert!(window.has_more);
    assert_eq!(window.events, read[..4]);
    let window = store.read_stream_window(&stream, 5).await.unwrap();
    assert!(!window.has_more && window.events == read);
}

pub(super) async fn the_log_passes_over_workflow_events_however_many(url: String) {
    let store = DynamoDbEventStore::new(fresh(&url).await);
    append(&store, &order(), 0, 1).await;
    append(&store, &workflow(), 0, 33).await;
    append(&store, &order(), 0, 2).await;

    // One at a time, each answer DynamoDB gives holds a single row.
    assert_eq!(positions(&store.read_all(0, 1).await.unwrap()), [1]);
    assert_eq!(positions(&store.read_all(1, 1).await.unwrap()), [35]);
    assert_eq!(positions(&store.read_all(0, 2).await.unwrap()), [1, 35]);
    assert_eq!(positions(&store.read_all(0, 9).await.unwrap()), [1, 35, 36]);
    assert!(store.read_all(36, 9).await.unwrap().is_empty());
    assert!(store.read_all(99, 9).await.unwrap().is_empty());
    assert!(store.read_all(0, 0).await.unwrap().is_empty());
}

pub(super) async fn appends_side_by_side_leave_no_gap_and_no_reader_sees_one(url: String) {
    const WRITERS: usize = 8;
    const APPENDS: u32 = 6;
    let store = DynamoDbEventStore::new(fresh(&url).await);
    let writers: Vec<_> = (0..WRITERS)
        .map(|_| {
            let store = store.clone();
            tokio::spawn(async move {
                let stream = order();
                for round in 0..APPENDS {
                    append(&store, &stream, round * 2, 2).await;
                }
            })
        })
        .collect();
    let every = WRITERS * APPENDS as usize * 2;

    // A reader that goes on from its last event, as the dispatch does.
    let mut seen = Vec::new();
    while seen.len() < every {
        let after = seen.last().copied().unwrap_or(0);
        seen.extend(positions(&store.read_all(after, 5).await.unwrap()));
    }
    for writer in writers {
        writer.await.unwrap();
    }

    assert!(seen.iter().copied().eq(1..=every as i64), "{seen:?}");
}

pub(super) async fn a_position_still_settling_is_waited_for(url: String) {
    let connection = fresh(&url).await;
    let store = DynamoDbEventStore::new(connection.clone());
    let table = table(connection.settings());
    append(&store, &order(), 0, 4).await;
    // The log as a query may meet it while the append commits.
    let late = table.take("$log", 2).await;

    let (read, ()) = tokio::join!(store.read_all(0, 10), async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        table.put(late).await;
    });

    assert_eq!(positions(&read.unwrap()), [1, 2, 3, 4]);
}

pub(super) async fn a_position_that_never_settles_stops_the_log_before_it(url: String) {
    let connection = fresh(&url).await;
    let store = DynamoDbEventStore::new(connection.clone());
    append(&store, &order(), 0, 4).await;
    table(connection.settings()).take("$log", 3).await;

    assert_eq!(positions(&store.read_all(0, 10).await.unwrap()), [1, 2]);

    let stopped = store.read_all(2, 10).await.unwrap_err();
    assert_eq!(
        error_chain(&stopped),
        "the event store failed during a read: the log holds events after position 3 and none at it"
    );
    let ReadError::Storage(error) = stopped else {
        panic!("{stopped:?}")
    };
    assert!(matches!(
        *error.downcast::<DynamoDbError>().unwrap(),
        DynamoDbError::LogGap { position: 3 }
    ));
}

pub(super) async fn a_version_still_settling_is_waited_for(url: String) {
    let connection = fresh(&url).await;
    let store = DynamoDbEventStore::new(connection.clone());
    let table = table(connection.settings());
    let stream = order();
    append(&store, &stream, 0, 3).await;
    let late = table.take(stream.as_str(), 2).await;

    let (read, ()) = tokio::join!(store.read_stream(&stream, 1), async {
        tokio::time::sleep(Duration::from_millis(5)).await;
        table.put(late).await;
    });

    let versions: Vec<_> = read
        .unwrap()
        .iter()
        .map(|event| event.stream_version)
        .collect();
    assert_eq!(versions, [2, 3]);
}

// What loads a stream refuses a history with a hole in it, in the same words on every store.
pub(super) async fn a_version_that_never_settles_is_left_to_the_reader(url: String) {
    let connection = fresh(&url).await;
    let store = DynamoDbEventStore::new(connection.clone());
    let stream = order();
    append(&store, &stream, 0, 4).await;
    table(connection.settings()).take(stream.as_str(), 2).await;

    let read = store.read_stream(&stream, 0).await.unwrap();
    let versions: Vec<_> = read.iter().map(|event| event.stream_version).collect();
    assert_eq!(versions, [1, 3, 4]);

    // Nor does an append on a version the stream never reached fill it.
    let refused = store.append(&stream, 2, &events(&stream, 3, 3)).await;
    assert!(
        matches!(refused, Err(kernel::AppendError::Concurrency { .. })),
        "{refused:?}"
    );
}
