//! The outbox relay against the rows of the shared schema, and the read `workers --status` makes
//! of them.

use std::sync::Mutex;
use std::time::Duration;

use event_store_sqlserver::{
    RELAY_LOCK_RESOURCE, SqlServerEventStore, SqlServerOutboxRelay, SqlServerPool, dispatch_health,
};
use kernel::{
    BoxError, DispatchHealth, EventBus, EventStore, RelayedEvent, RetryPolicy, Timestamp,
};
use serde_json::Value;

use super::{
    Server, event, holding, json_rows, order_stream, run, run_with, until_waiting, workflow_stream,
};

pub(super) async fn the_relay_offers_every_pending_event_in_log_order_once(server: Server) {
    let (pool, store) = server.fresh_pool_and_store().await;
    let first = order_stream();
    let second = order_stream();
    store
        .append(&first, 0, &[event(&first, 1, r#"{"n":1}"#)])
        .await
        .unwrap();
    // A workflow's event takes a global position and no outbox row, so from here on the two
    // numberings differ and a relay that confused them would be caught.
    let workflow = workflow_stream();
    store
        .append_process_manager_events(&workflow, 0, &[event(&workflow, 1, "{}")])
        .await
        .unwrap();
    store
        .append(&second, 0, &[event(&second, 1, r#"{"n":2}"#)])
        .await
        .unwrap();
    store
        .append(&first, 1, &[event(&first, 2, r#"{"n":3}"#)])
        .await
        .unwrap();
    let relay = pinned(pool.clone());
    let bus = Bus::default();

    assert_eq!(relay.relay_pending(at("09:00:00"), &bus).await.unwrap(), 3);

    let logged: Vec<RelayedEvent> = store
        .read_all(0, 10)
        .await
        .unwrap()
        .into_iter()
        .map(RelayedEvent::from)
        .collect();
    assert_eq!(bus.published(), logged);
    assert_eq!(bus.positions(), [1, 3, 4]);
    assert_eq!(column(&pool, "sent_utc").await, ["2026-03-16T09:00:00Z"; 3]);
    assert_eq!(relay.relay_pending(at("09:00:01"), &bus).await.unwrap(), 0);
    assert_eq!(bus.published().len(), 3);
}

pub(super) async fn a_refused_event_holds_back_every_event_after_it(server: Server) {
    let (pool, positions) = three_pending_events(&server).await;
    let relay = pinned(pool.clone());
    let refusing = Bus::refusing(positions[1]);

    assert_eq!(
        relay
            .relay_pending(at("09:00:00"), &refusing)
            .await
            .unwrap(),
        2
    );

    assert_eq!(refusing.positions(), positions[..2]);
    let rows = outbox_rows(&pool).await;
    assert_eq!(rows[0]["sent_utc"], "2026-03-16T09:00:00Z");
    assert_eq!(rows[1]["sent_utc"], Value::Null);
    assert_eq!(rows[1]["attempt_count"], 1);
    assert_eq!(rows[1]["last_error"], "the read model is down");
    // Half of the first second's wait.
    assert_eq!(rows[1]["next_attempt_at"], "2026-03-16T09:00:00.5Z");
    assert_eq!(rows[2]["sent_utc"], Value::Null);
    assert_eq!(rows[2]["attempt_count"], 0);

    let taking = Bus::default();
    assert_eq!(
        relay
            .relay_pending(at("09:00:00.499999"), &taking)
            .await
            .unwrap(),
        0,
        "the event after the refused one overtook it"
    );
    assert_eq!(
        relay
            .relay_pending(at("09:00:00.5"), &taking)
            .await
            .unwrap(),
        2
    );
    assert_eq!(taking.positions(), positions[1..]);
}

pub(super) async fn the_tenth_refusal_quarantines_the_event_and_holds_back_the_rest(
    server: Server,
) {
    let (pool, positions) = three_pending_events(&server).await;
    let relay = pinned(pool.clone());
    let refusing = Bus::refusing(positions[0]);
    let pending = outbox_rows(&pool).await[0].clone();

    // Ten refusals, each at the instant the last one set: 0.5 + 1 + 2 + ... + 128 seconds.
    let mut now = at("09:00:00");
    relay.relay_pending(now, &refusing).await.unwrap();
    for _ in 2..=10 {
        now = Timestamp::parse(
            outbox_rows(&pool).await[0]["next_attempt_at"]
                .as_str()
                .unwrap(),
        )
        .unwrap();
        relay.relay_pending(now, &refusing).await.unwrap();
    }

    assert_eq!(now, at("09:04:15.5"));
    let quarantined = json_rows(&pool, "SELECT * FROM event_store.outbox_quarantine").await;
    assert_eq!(quarantined.len(), 1);
    let quarantined = &quarantined[0];
    for kept in [
        "outbox_id",
        "event_id",
        "event_type",
        "event_version",
        "payload",
        "metadata",
        "occurred_utc",
    ] {
        assert_eq!(quarantined[kept], pending[kept], "{kept}");
    }
    assert_eq!(quarantined["attempt_count"], 10);
    assert_eq!(quarantined["final_error"], "the read model is down");
    assert_eq!(quarantined["quarantined_at"], "2026-03-16T09:04:15.5Z");

    // A quarantined event is a barrier: nothing after it moves until an operator acts.
    let taking = Bus::default();
    assert_eq!(
        relay
            .relay_pending(Timestamp::parse("2027-01-01T00:00:00Z").unwrap(), &taking)
            .await
            .unwrap(),
        0
    );
    assert!(taking.published().is_empty());
    assert_eq!(outbox_rows(&pool).await.len(), 2);
}

pub(super) async fn one_batch_offers_at_most_a_hundred_events(server: Server) {
    let (pool, store) = server.fresh_pool_and_store().await;
    for n in 0..101 {
        let stream = order_stream();
        store
            .append(&stream, 0, &[event(&stream, 1, &format!(r#"{{"n":{n}}}"#))])
            .await
            .unwrap();
    }
    let relay = pinned(pool);
    let bus = Bus::default();

    assert_eq!(
        relay.relay_pending(at("09:00:00"), &bus).await.unwrap(),
        100
    );
    assert_eq!(relay.relay_pending(at("09:00:00"), &bus).await.unwrap(), 1);
    assert_eq!(
        bus.positions(),
        (1..=101).collect::<Vec<i64>>(),
        "the second batch began where the first ended"
    );
}

pub(super) async fn one_lane_relays_at_a_time(server: Server) {
    let (pool, _) = three_pending_events(&server).await;
    let relay = pinned(pool.clone());
    let bus = Bus::default();
    let other_worker = holding(&pool, RELAY_LOCK_RESOURCE).await;

    assert_eq!(relay.relay_pending(at("09:00:00"), &bus).await.unwrap(), 0);
    assert!(bus.published().is_empty());

    let mut other_worker = other_worker;
    other_worker.client().rollback_transaction().await.unwrap();
    assert_eq!(relay.relay_pending(at("09:00:00"), &bus).await.unwrap(), 3);
}

pub(super) async fn a_batch_cut_short_offers_its_events_again(server: Server) {
    let (pool, positions) = three_pending_events(&server).await;
    let relay = pinned(pool);
    let stalled = Bus {
        stalling: Some(positions[1]),
        ..Bus::default()
    };

    let cut_short = tokio::time::timeout(
        Duration::from_millis(200),
        relay.relay_pending(at("09:00:00"), &stalled),
    )
    .await;

    assert!(cut_short.is_err(), "the stalled batch finished");
    assert_eq!(stalled.positions(), positions[..1]);
    // The rollback undoes the mark that the first event was taken; the rollback trails the cut
    // by a moment.
    let next_worker = Bus::default();
    for _ in 0..100 {
        if relay
            .relay_pending(at("09:00:00"), &next_worker)
            .await
            .unwrap()
            > 0
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(next_worker.positions(), positions);
}

pub(super) async fn a_row_this_host_refuses_is_refused_in_its_place(server: Server) {
    let (pool, positions) = three_pending_events(&server).await;
    run_with(
        &pool,
        "UPDATE event_store.outbox SET metadata = '{\"not\": \"metadata\"}' \
         WHERE global_position = @P1",
        &[&positions[0]],
    )
    .await;
    let bus = Bus::default();

    assert_eq!(
        pinned(pool.clone())
            .relay_pending(at("09:00:00"), &bus)
            .await
            .unwrap(),
        1
    );

    assert!(bus.published().is_empty());
    let rows = outbox_rows(&pool).await;
    assert_eq!(rows[0]["attempt_count"], 1);
    let error = rows[0]["last_error"].as_str().unwrap();
    assert!(error.contains("metadata is refused"), "{error}");
    assert_eq!(rows[1]["attempt_count"], 0);
    assert_eq!(rows[1]["sent_utc"], Value::Null);
}

pub(super) async fn a_negative_attempt_count_fails_once_in_its_place(server: Server) {
    let (pool, positions) = three_pending_events(&server).await;
    run_with(
        &pool,
        "UPDATE event_store.outbox SET attempt_count = -1 WHERE global_position = @P1",
        &[&positions[0]],
    )
    .await;
    let relay = pinned(pool.clone());
    let bus = Bus::default();

    assert_eq!(relay.relay_pending(at("09:00:00"), &bus).await.unwrap(), 1);

    assert!(bus.published().is_empty());
    let rows = outbox_rows(&pool).await;
    assert_eq!(rows[0]["attempt_count"], 1);
    let error = rows[0]["last_error"].as_str().unwrap();
    assert!(
        error.contains("attempt_count is refused: -1 is negative"),
        "{error}"
    );
    // Counted again from zero, the event backs off as a first refusal does, then goes out
    // ahead of the rest.
    assert_eq!(
        relay.relay_pending(at("09:00:00.5"), &bus).await.unwrap(),
        3
    );
    assert_eq!(bus.positions(), positions);
}

// Reading past a locked row would let the events after it overtake it, so the relay waits, as
// C#'s does: UPDLOCK without READPAST.
pub(super) async fn a_row_another_transaction_holds_is_waited_for_never_passed(server: Server) {
    let (pool, positions) = three_pending_events(&server).await;
    let mut other = pool.acquire().await.unwrap();
    let client = other.client();
    client.begin_transaction().await.unwrap();
    client
        .execute(
            "UPDATE event_store.outbox SET last_error = NULL WHERE global_position = @P1",
            &[&positions[0]],
        )
        .await
        .unwrap();
    let batch = {
        let relay = pinned(pool.clone());
        tokio::spawn(async move {
            let bus = Bus::default();
            relay.relay_pending(at("09:00:00"), &bus).await.unwrap();
            bus.positions()
        })
    };
    until_waiting(&pool, 1).await;
    assert!(!batch.is_finished());

    client.commit_transaction().await.unwrap();

    assert_eq!(batch.await.unwrap(), positions);
}

pub(super) async fn dispatch_health_reads_the_head_of_the_outbox(server: Server) {
    let empty = DispatchHealth {
        source: "SQL Server outbox",
        pending_position: None,
        pending_since: None,
        last_success: None,
        quarantined: Some(0),
        attempts: None,
        retry_at: None,
        incomplete: false,
    };
    assert_eq!(health(&server.fresh_database().await).await, empty);

    let (pool, positions) = three_pending_events(&server).await;
    let relay = pinned(pool.clone());
    relay
        .relay_pending(at("09:00:00"), &Bus::refusing(positions[1]))
        .await
        .unwrap();
    let rows = outbox_rows(&pool).await;
    let enqueued = |row: usize| Timestamp::parse(rows[row]["enqueued_utc"].as_str().unwrap()).ok();

    // The head waits out its backoff, and still it is the head, not the row behind it.
    let refused = DispatchHealth {
        pending_position: Some(positions[1]),
        pending_since: enqueued(1),
        last_success: Some(at("09:00:00")),
        attempts: Some(1),
        retry_at: Some(at("09:00:00.5")),
        ..empty.clone()
    };
    assert_eq!(health(&pool).await, refused);

    run(
        &pool,
        "UPDATE event_store.outbox SET attempt_count = 9 WHERE attempt_count = 1",
    )
    .await;
    relay
        .relay_pending(at("09:00:01"), &Bus::refusing(positions[1]))
        .await
        .unwrap();
    assert_eq!(
        health(&pool).await,
        DispatchHealth {
            pending_position: Some(positions[2]),
            pending_since: enqueued(2),
            last_success: Some(at("09:00:00")),
            quarantined: Some(1),
            attempts: Some(0),
            retry_at: None,
            ..empty
        }
    );
}

// ---------------------------------------------------------------------------------------------
// Support

/// The relay every check uses: C#'s retry curve with the jitter pinned at a half, so every
/// backoff instant is exact.
fn pinned(pool: SqlServerPool) -> SqlServerOutboxRelay {
    SqlServerOutboxRelay::with_retry(pool, RetryPolicy::CSHARP, || 0.5)
}

fn at(time: &str) -> Timestamp {
    Timestamp::parse(&format!("2026-03-16T{time}Z")).unwrap()
}

/// Three events pending in the outbox, one stream each, and their global positions.
async fn three_pending_events(server: &Server) -> (SqlServerPool, Vec<i64>) {
    let pool = server.fresh_database().await;
    let store = SqlServerEventStore::new(pool.clone());
    for n in 1..=3 {
        let stream = order_stream();
        store
            .append(&stream, 0, &[event(&stream, 1, &format!(r#"{{"n":{n}}}"#))])
            .await
            .unwrap();
    }
    let positions = store
        .read_all(0, 10)
        .await
        .unwrap()
        .iter()
        .map(|recorded| recorded.global_position)
        .collect();
    (pool, positions)
}

/// Every outbox row, oldest first.
async fn outbox_rows(pool: &SqlServerPool) -> Vec<Value> {
    json_rows(pool, "SELECT * FROM event_store.outbox ORDER BY outbox_id").await
}

async fn health(pool: &SqlServerPool) -> DispatchHealth {
    dispatch_health(pool.acquire().await.unwrap().client())
        .await
        .unwrap()
}

async fn column(pool: &SqlServerPool, name: &str) -> Vec<Value> {
    outbox_rows(pool)
        .await
        .into_iter()
        .map(|row| row[name].clone())
        .collect()
}

/// A bus that records what it is offered, and refuses or stalls on one position when told to.
#[derive(Default)]
struct Bus {
    published: Mutex<Vec<RelayedEvent>>,
    refusing: Option<i64>,
    stalling: Option<i64>,
}

impl Bus {
    fn refusing(position: i64) -> Self {
        Self {
            refusing: Some(position),
            ..Self::default()
        }
    }

    fn published(&self) -> Vec<RelayedEvent> {
        self.published.lock().unwrap().clone()
    }

    fn positions(&self) -> Vec<i64> {
        self.published()
            .iter()
            .map(|event| event.global_position)
            .collect()
    }
}

impl EventBus for Bus {
    async fn publish(&self, event: &RelayedEvent) -> Result<(), BoxError> {
        if self.stalling == Some(event.global_position) {
            std::future::pending::<()>().await;
        }
        self.published.lock().unwrap().push(event.clone());
        if self.refusing == Some(event.global_position) {
            return Err("the read model is down".into());
        }
        Ok(())
    }
}
