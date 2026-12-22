//! What a status report reads of the dispatch.

use event_store_dynamodb::{DynamoDbError, DynamoDbEventStore, dispatch_health};
use kernel::{Clock as _, DispatchHealth, SystemClock, Timestamp};

use super::fresh;
use super::given::{append, at, order, table, workflow};

fn nothing_left(last_success: Option<Timestamp>) -> DispatchHealth {
    DispatchHealth {
        source: "DynamoDB stream",
        pending_position: None,
        pending_since: None,
        last_success,
        quarantined: None,
        attempts: None,
        retry_at: None,
        incomplete: false,
    }
}

pub(super) async fn the_first_event_past_the_checkpoint_waits_since_it_was_written(url: String) {
    let connection = fresh(&url).await;
    let store = DynamoDbEventStore::new(connection.clone());
    let last_success = Some(at("2026-03-14T10:00:00Z"));
    assert_eq!(
        dispatch_health(&connection, 0, last_success).await.unwrap(),
        nothing_left(last_success)
    );

    append(&store, &workflow(), 0, 2).await;
    let before = SystemClock.now();
    append(&store, &order(), 0, 2).await;
    append(&store, &workflow(), 0, 1).await;

    for (checkpoint, pending) in [(0, 3), (2, 3), (3, 4)] {
        let health = dispatch_health(&connection, checkpoint, None)
            .await
            .unwrap();
        assert_eq!(health.pending_position, Some(pending));
        // When it was written, not when it occurred.
        let since = health.pending_since.unwrap();
        let elapsed = since.as_datetime() - before.as_datetime();
        assert!(
            (-1..5_000).contains(&elapsed.num_milliseconds()),
            "{since} against {before}"
        );
        assert_eq!(
            health,
            DispatchHealth {
                pending_position: Some(pending),
                pending_since: Some(since),
                ..nothing_left(None)
            }
        );
    }
    // On the last aggregate event, on the last event, and past the log.
    for checkpoint in [4, 5, 9] {
        assert_eq!(
            dispatch_health(&connection, checkpoint, last_success)
                .await
                .unwrap(),
            nothing_left(last_success)
        );
    }
}

pub(super) async fn workflow_events_alone_leave_nothing_to_deliver(url: String) {
    let connection = fresh(&url).await;
    let store = DynamoDbEventStore::new(connection.clone());
    append(&store, &workflow(), 0, 33).await;
    append(&store, &workflow(), 0, 33).await;

    // More than one page of them, and the counter names no aggregate's event.
    assert_eq!(
        dispatch_health(&connection, 0, None).await.unwrap(),
        nothing_left(None)
    );
}

pub(super) async fn a_long_stretch_of_workflow_events_is_reported_as_incomplete(url: String) {
    let connection = fresh(&url).await;
    let store = DynamoDbEventStore::new(connection.clone());
    for _ in 0..8 {
        append(&store, &workflow(), 0, 32).await;
    }
    append(&store, &order(), 0, 1).await;

    // 256 workflow events are as far as a check looks.
    assert_eq!(
        dispatch_health(&connection, 0, None).await.unwrap(),
        DispatchHealth {
            incomplete: true,
            ..nothing_left(None)
        }
    );
    let health = dispatch_health(&connection, 1, None).await.unwrap();
    assert_eq!(
        (health.pending_position, health.incomplete),
        (Some(257), false)
    );
}

pub(super) async fn an_event_without_its_time_is_reported_as_incomplete(url: String) {
    let connection = fresh(&url).await;
    let store = DynamoDbEventStore::new(connection.clone());
    let table = table(connection.settings());
    append(&store, &order(), 0, 1).await;
    let mut row = table.take("$log", 1).await;
    row.remove("enqueued_utc");
    table.put(row).await;

    assert_eq!(
        dispatch_health(&connection, 0, None).await.unwrap(),
        DispatchHealth {
            pending_position: Some(1),
            incomplete: true,
            ..nothing_left(None)
        }
    );
}

pub(super) async fn a_table_without_its_counter_has_no_report(url: String) {
    let connection = fresh(&url).await;
    table(connection.settings()).take("$counter", 0).await;

    let report = dispatch_health(&connection, 0, None).await;

    assert!(
        matches!(report, Err(DynamoDbError::CounterMissing { .. })),
        "{report:?}"
    );
}
