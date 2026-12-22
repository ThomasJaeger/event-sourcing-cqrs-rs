//! The subscription: what it delivers, what it records, and where it goes on.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use event_store_kurrent::{
    KurrentConnection, KurrentEventStore, KurrentSubscription, SubscriptionError, dispatch_health,
};
use kernel::{
    BoxError, Clock as _, DispatchCheckpoint, DispatchHealth, EventBus, EventStore, RecordedEvent,
    RelayedEvent, StreamId, SystemClock,
};
use kurrentdb::EventData;
use serde_json::json;

use super::store::write_raw;
use super::{at, connect, event, events, order, workflow};

/// A checkpoint in memory, and every call made of it.
#[derive(Clone, Default)]
pub(super) struct Checkpoint(Arc<Mutex<Kept>>);

#[derive(Default)]
struct Kept {
    position: i64,
    delivered: Vec<i64>,
    passed: Vec<i64>,
    broken: bool,
}

impl Checkpoint {
    pub(super) fn starting_at(position: i64) -> Self {
        let checkpoint = Self::default();
        checkpoint.0.lock().unwrap().position = position;
        checkpoint
    }

    pub(super) fn delivered_positions(&self) -> Vec<i64> {
        self.0.lock().unwrap().delivered.clone()
    }

    fn passed_positions(&self) -> Vec<i64> {
        self.0.lock().unwrap().passed.clone()
    }
}

impl DispatchCheckpoint for Checkpoint {
    async fn position(&self) -> Result<i64, BoxError> {
        Ok(self.0.lock().unwrap().position)
    }

    async fn delivered(&self, position: i64) -> Result<(), BoxError> {
        let mut kept = self.0.lock().unwrap();
        if kept.broken {
            return Err("the checkpoint's database went away".into());
        }
        kept.position = kept.position.max(position);
        kept.delivered.push(position);
        Ok(())
    }

    async fn passed(&self, position: i64) -> Result<(), BoxError> {
        let mut kept = self.0.lock().unwrap();
        kept.position = kept.position.max(position);
        kept.passed.push(position);
        Ok(())
    }
}

/// A bus that keeps what it is offered, and refuses the event at one position.
#[derive(Clone, Default)]
pub(super) struct Bus {
    offered: Arc<Mutex<Vec<RelayedEvent>>>,
    refused: Option<i64>,
}

impl Bus {
    fn refusing(position: i64) -> Self {
        Self {
            refused: Some(position),
            ..Self::default()
        }
    }

    pub(super) fn offered(&self) -> Vec<RelayedEvent> {
        self.offered.lock().unwrap().clone()
    }

    fn positions(&self) -> Vec<i64> {
        self.offered()
            .iter()
            .map(|event| event.global_position)
            .collect()
    }
}

impl EventBus for Bus {
    async fn publish(&self, event: &RelayedEvent) -> Result<(), BoxError> {
        self.offered.lock().unwrap().push(event.clone());
        if self.refused == Some(event.global_position) {
            return Err("the read model's database went away".into());
        }
        Ok(())
    }
}

/// Runs a subscription until `settled` holds. `None` when it still ran then, and otherwise the
/// error it ended with.
pub(super) async fn follow(
    connection: &KurrentConnection,
    checkpoint: &Checkpoint,
    bus: &Bus,
    settled: impl Fn() -> bool,
) -> Option<SubscriptionError> {
    let subscription = KurrentSubscription::new(connection.clone(), checkpoint.clone());
    let watching = async {
        while !settled() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        // Long enough for anything wrongly delivered after the last expected event to show.
        tokio::time::sleep(Duration::from_millis(300)).await;
    };
    let outcome = tokio::time::timeout(Duration::from_secs(30), async {
        tokio::select! {
            ended = subscription.run(bus) => ended.err(),
            () = watching => None,
        }
    });
    outcome.await.expect("the subscription did not settle")
}

async fn appended(store: &KurrentEventStore, stream: &StreamId, count: u32) -> Vec<RecordedEvent> {
    let batch = events(stream, count);
    if stream.is_process_manager() {
        store
            .append_process_manager_events(stream, 0, &batch)
            .await
            .unwrap();
    } else {
        store.append(stream, 0, &batch).await.unwrap();
    }
    store.read_stream(stream, 0).await.unwrap()
}

pub(super) async fn every_aggregate_event_is_delivered_in_order_and_recorded(node: String) {
    let connection = connect(&node);
    let store = KurrentEventStore::new(connection.clone());
    let (checkpoint, bus) = (Checkpoint::default(), Bus::default());
    let mut expected = appended(&store, &order(), 3).await;
    appended(&store, &workflow(), 2).await;

    // Two events are there before the subscription, and the rest arrive while it runs.
    let live = async {
        while bus.offered().len() < 3 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        appended(&store, &workflow(), 1).await;
        appended(&store, &order(), 2).await
    };
    let (ended, live) = tokio::join!(
        follow(&connection, &checkpoint, &bus, || {
            checkpoint.delivered_positions().len() == 5
        }),
        live,
    );

    assert!(ended.is_none(), "{ended:?}");
    expected.extend(live);
    let expected: Vec<_> = expected.into_iter().map(RelayedEvent::from).collect();
    assert_eq!(bus.offered(), expected);
    assert_eq!(checkpoint.delivered_positions(), bus.positions());
}

pub(super) async fn a_subscription_goes_on_after_its_checkpoint(node: String) {
    let connection = connect(&node);
    let store = KurrentEventStore::new(connection.clone());
    let log = appended(&store, &order(), 4).await;
    // In the middle of one append, where a host may well stop.
    let checkpoint = Checkpoint::starting_at(log[1].global_position);
    let bus = Bus::default();

    let ended = follow(&connection, &checkpoint, &bus, || {
        checkpoint.delivered_positions().len() == 2
    })
    .await;

    assert!(ended.is_none(), "{ended:?}");
    assert_eq!(
        bus.positions(),
        [log[2].global_position, log[3].global_position]
    );
}

pub(super) async fn a_refused_event_holds_back_every_later_one(node: String) {
    let connection = connect(&node);
    let store = KurrentEventStore::new(connection.clone());
    let log = appended(&store, &order(), 3).await;
    let refused = log[1].global_position;
    let checkpoint = Checkpoint::default();

    for _ in 0..2 {
        let bus = Bus::refusing(refused);
        match follow(&connection, &checkpoint, &bus, || false).await {
            Some(SubscriptionError::Refused { position, source }) => {
                assert_eq!(position, refused);
                assert_eq!(source.to_string(), "the read model's database went away");
            }
            other => panic!("{other:?}"),
        }
        assert_eq!(bus.positions().last(), Some(&refused));
    }
    // The first event once, though the subscription ran twice.
    assert_eq!(checkpoint.delivered_positions(), [log[0].global_position]);

    let bus = Bus::default();
    let ended = follow(&connection, &checkpoint, &bus, || {
        checkpoint.delivered_positions().len() == 3
    })
    .await;
    assert!(ended.is_none(), "{ended:?}");
    assert_eq!(bus.positions(), [refused, log[2].global_position]);
}

pub(super) async fn an_event_that_does_not_read_holds_back_every_later_one(node: String) {
    let connection = connect(&node);
    let store = KurrentEventStore::new(connection.clone());
    let read = appended(&store, &order(), 1).await;
    let foreign = write_raw(
        &node,
        "someone-elses",
        EventData::json("Noted", &json!({})).unwrap(),
    )
    .await;
    appended(&store, &order(), 1).await;
    let (checkpoint, bus) = (Checkpoint::default(), Bus::default());

    let ended = follow(&connection, &checkpoint, &bus, || false).await;

    match ended {
        Some(SubscriptionError::Read(error)) => {
            assert!(error.to_string().contains(&foreign.to_string()), "{error}")
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(bus.positions(), [read[0].global_position]);
}

pub(super) async fn a_checkpoint_that_cannot_be_kept_ends_the_subscription(node: String) {
    let connection = connect(&node);
    let store = KurrentEventStore::new(connection.clone());
    let log = appended(&store, &order(), 2).await;
    let (checkpoint, bus) = (Checkpoint::default(), Bus::default());
    checkpoint.0.lock().unwrap().broken = true;

    let ended = follow(&connection, &checkpoint, &bus, || false).await;

    assert!(
        matches!(ended, Some(SubscriptionError::Checkpoint { position, .. })
            if position == log[0].global_position),
        "{ended:?}"
    );
    assert_eq!(bus.positions(), [log[0].global_position]);
}

// The server reports how far it has looked while a subscription catches up, so a host that starts
// again does not look through the same workflow events.
pub(super) async fn a_long_stretch_without_aggregates_is_recorded_as_passed(node: String) {
    let connection = connect(&node);
    let store = KurrentEventStore::new(connection.clone());
    let first = appended(&store, &order(), 1).await[0].global_position;
    for _ in 0..5 {
        appended(&store, &workflow(), 100).await;
    }
    let (checkpoint, bus) = (Checkpoint::default(), Bus::default());

    let ended = follow(&connection, &checkpoint, &bus, || {
        checkpoint
            .passed_positions()
            .last()
            .is_some_and(|&passed| passed > first)
    })
    .await;

    assert!(ended.is_none(), "{ended:?}");
    assert_eq!(bus.positions(), [first]);
    assert_eq!(checkpoint.delivered_positions(), [first]);
}

pub(super) async fn dispatch_health_reads_the_first_event_past_the_checkpoint(node: String) {
    let connection = connect(&node);
    let store = KurrentEventStore::new(connection.clone());
    let last_success = Some(at("2026-03-14T10:00:00Z"));
    let nothing_left = DispatchHealth {
        source: "KurrentDB subscription",
        pending_position: None,
        pending_since: None,
        last_success,
        quarantined: None,
        attempts: None,
        retry_at: None,
        incomplete: false,
    };
    appended(&store, &workflow(), 2).await;
    assert_eq!(
        dispatch_health(&connection, 0, last_success).await.unwrap(),
        nothing_left
    );

    let before = SystemClock.now();
    let log = appended(&store, &order(), 3).await;

    // Before the first event, and on each but the last.
    let checkpoints = [0, log[0].global_position, log[1].global_position];
    for (checkpoint, pending) in checkpoints.into_iter().zip(&log) {
        let health = dispatch_health(&connection, checkpoint, None)
            .await
            .unwrap();
        assert_eq!(health.pending_position, Some(pending.global_position));
        assert_eq!(health.last_success, None);
        // When the server recorded it, not when it occurred. The container shares this clock.
        let since = health.pending_since.unwrap();
        let elapsed = since.as_datetime() - before.as_datetime();
        assert!(elapsed.num_seconds().abs() < 5, "{since} against {before}");
    }
    assert_eq!(
        dispatch_health(&connection, log[2].global_position, last_success)
            .await
            .unwrap(),
        nothing_left
    );
    // An event the subscription has not reached waits, whatever its own instant says.
    let stream = order();
    store
        .append(&stream, 0, &[event(&stream, 1)])
        .await
        .unwrap();
    assert!(
        dispatch_health(&connection, log[2].global_position, None)
            .await
            .unwrap()
            .pending_position
            .is_some()
    );
}
