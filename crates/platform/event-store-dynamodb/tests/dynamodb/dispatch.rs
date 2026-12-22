//! The dispatch: what it delivers, what it records, and where it goes on.

use std::time::Duration;

use event_store_dynamodb::{
    DynamoDbConnection, DynamoDbDispatchError, DynamoDbError, DynamoDbEventStore, provision,
};
use kernel::{EventStore, RelayedEvent};

use super::feed::{Bus, Checkpoint, follow};
use super::given::{append, order, table, workflow};
use super::{fresh, unprovisioned};

/// A provisioned table whose stream can be followed, which on LocalStack comes a moment after the
/// table serves. A host's dispatch ends there and runs again.
async fn streaming(service_url: &str) -> DynamoDbConnection {
    let connection = fresh(service_url).await;
    for _ in 0..50 {
        let (checkpoint, bus) = (Checkpoint::default(), Bus::default());
        match follow(&connection, &checkpoint, &bus, || true).await {
            None => return connection,
            Some(DynamoDbDispatchError::Stream(DynamoDbError::NoStream { .. })) => {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Some(other) => panic!("{other:?}"),
        }
    }
    panic!("the table's stream never came up");
}

pub(super) async fn every_aggregate_event_is_delivered_in_order_and_recorded(url: String) {
    let connection = streaming(&url).await;
    let store = DynamoDbEventStore::new(connection.clone());
    let (checkpoint, bus) = (Checkpoint::default(), Bus::default());
    append(&store, &order(), 0, 3).await;
    append(&store, &workflow(), 0, 2).await;

    // Some events are there before the dispatch, and the rest are stored while it waits.
    let live = async {
        while bus.offered().len() < 3 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        for _ in 0..2 {
            tokio::time::sleep(Duration::from_millis(700)).await;
            append(&store, &workflow(), 0, 1).await;
            append(&store, &order(), 0, 2).await;
        }
    };
    let (ended, ()) = tokio::join!(
        follow(&connection, &checkpoint, &bus, || {
            checkpoint.delivered_positions().len() == 7
        }),
        live,
    );

    assert!(ended.is_none(), "{ended:?}");
    let log = store.read_all(0, 100).await.unwrap();
    let expected: Vec<_> = log.into_iter().map(RelayedEvent::from).collect();
    assert_eq!(bus.offered(), expected);
    assert_eq!(checkpoint.delivered_positions(), [1, 2, 3, 7, 8, 10, 11]);
}

pub(super) async fn a_dispatch_goes_on_after_its_checkpoint(url: String) {
    let connection = streaming(&url).await;
    let store = DynamoDbEventStore::new(connection.clone());
    append(&store, &order(), 0, 4).await;
    // In the middle of one append, where a host may well stop.
    let (checkpoint, bus) = (Checkpoint::starting_at(2), Bus::default());

    let ended = follow(&connection, &checkpoint, &bus, || {
        checkpoint.delivered_positions().len() == 2
    })
    .await;

    assert!(ended.is_none(), "{ended:?}");
    assert_eq!(bus.positions(), [3, 4]);
}

pub(super) async fn a_refused_event_holds_back_every_later_one(url: String) {
    let connection = streaming(&url).await;
    let store = DynamoDbEventStore::new(connection.clone());
    append(&store, &order(), 0, 3).await;
    let checkpoint = Checkpoint::default();

    for _ in 0..2 {
        let bus = Bus::refusing(2);
        match follow(&connection, &checkpoint, &bus, || false).await {
            Some(DynamoDbDispatchError::Refused { position, source }) => {
                assert_eq!(position, 2);
                assert_eq!(source.to_string(), "the read model's database went away");
            }
            other => panic!("{other:?}"),
        }
        assert_eq!(bus.positions().last(), Some(&2));
    }
    // The first event once, though the dispatch ran twice.
    assert_eq!(checkpoint.delivered_positions(), [1]);

    let bus = Bus::default();
    let ended = follow(&connection, &checkpoint, &bus, || {
        checkpoint.delivered_positions().len() == 3
    })
    .await;
    assert!(ended.is_none(), "{ended:?}");
    assert_eq!(bus.positions(), [2, 3]);
}

pub(super) async fn an_event_that_does_not_read_holds_back_every_later_one(url: String) {
    let connection = streaming(&url).await;
    let store = DynamoDbEventStore::new(connection.clone());
    let table = table(connection.settings());
    append(&store, &order(), 0, 3).await;
    let mut row = table.take("$log", 2).await;
    row.remove("metadata");
    table.put(row).await;
    let (checkpoint, bus) = (Checkpoint::default(), Bus::default());

    let ended = follow(&connection, &checkpoint, &bus, || false).await;

    match ended {
        Some(DynamoDbDispatchError::Read(error)) => {
            assert!(error.to_string().contains("position 2"), "{error}");
        }
        other => panic!("{other:?}"),
    }
    assert!(!bus.positions().contains(&3), "{:?}", bus.positions());
}

pub(super) async fn a_checkpoint_that_cannot_be_kept_ends_the_dispatch(url: String) {
    let connection = streaming(&url).await;
    let store = DynamoDbEventStore::new(connection.clone());
    append(&store, &order(), 0, 2).await;
    let (checkpoint, bus) = (Checkpoint::broken(), Bus::default());

    let ended = follow(&connection, &checkpoint, &bus, || false).await;

    assert!(
        matches!(
            ended,
            Some(DynamoDbDispatchError::Checkpoint { position: 1, .. })
        ),
        "{ended:?}"
    );
    assert_eq!(bus.positions(), [1]);
}

pub(super) async fn a_table_without_a_stream_still_delivers_with_every_run(url: String) {
    let connection = unprovisioned(&url).await;
    let store = DynamoDbEventStore::new(connection.clone());
    // Someone made the table by hand. Provisioning leaves it as it is and seeds the counter.
    table(connection.settings()).make_without_a_stream().await;
    provision(&connection).await.unwrap();
    let (checkpoint, bus) = (Checkpoint::default(), Bus::default());

    for delivered in [2, 4] {
        append(&store, &order(), 0, 2).await;
        let ended = follow(&connection, &checkpoint, &bus, || false).await;
        assert!(
            matches!(
                ended,
                Some(DynamoDbDispatchError::Stream(
                    DynamoDbError::NoStream { .. }
                ))
            ),
            "{ended:?}"
        );
        assert!(bus.positions().iter().copied().eq(1..=delivered));
    }
}
