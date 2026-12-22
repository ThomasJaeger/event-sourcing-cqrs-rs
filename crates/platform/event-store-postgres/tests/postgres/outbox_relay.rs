//! The outbox relay and the wakeups, against the rows and the triggers of the shared schema.

use std::sync::Mutex;
use std::time::Duration;

use event_store_postgres::{
    DELAY_QUEUE_CHANNEL, OUTBOX_CHANNEL, PostgresDelayQueue, PostgresEventStore,
    PostgresOutboxRelay, RELAY_LOCK_KEY, Wakeups,
};
use kernel::{
    BoxError, CommandKey, DelayQueue, EventBus, EventStore, RelayedEvent, RetryPolicy,
    ScheduledCommand, StreamId, StreamPrefix, TenantId, Timestamp,
};
use serde_json::Value;
use sqlx::postgres::PgPool;
use uuid::Uuid;

use super::{Server, event, order_stream};

const WORKFLOW: StreamPrefix = StreamPrefix::process_manager("pm-order-fulfillment");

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
    let workflow = StreamId::new(WORKFLOW, TenantId::DEFAULT, Uuid::new_v4());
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
    assert_eq!(
        column(&pool, "sent_utc").await,
        ["2026-03-16T09:00:00+00:00"; 3]
    );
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
    assert_eq!(rows[0]["sent_utc"], "2026-03-16T09:00:00+00:00");
    assert_eq!(rows[1]["sent_utc"], Value::Null);
    assert_eq!(rows[1]["attempt_count"], 1);
    assert_eq!(rows[1]["last_error"], "the read model is down");
    // Half of the first second's wait.
    assert_eq!(rows[1]["next_attempt_at"], "2026-03-16T09:00:00.5+00:00");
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
    let quarantined = super::json_rows(
        &pool,
        "SELECT (to_jsonb(q) - 'quarantine_id')::text FROM event_store.outbox_quarantine q",
    )
    .await;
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
    assert_eq!(quarantined["quarantined_at"], "2026-03-16T09:04:15.5+00:00");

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
    let mut other_worker = pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(RELAY_LOCK_KEY)
        .execute(&mut *other_worker)
        .await
        .unwrap();

    assert_eq!(relay.relay_pending(at("09:00:00"), &bus).await.unwrap(), 0);
    assert!(bus.published().is_empty());

    other_worker.rollback().await.unwrap();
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
    sqlx::query(
        "UPDATE event_store.outbox SET metadata = '{\"not\": \"metadata\"}'::jsonb \
         WHERE global_position = $1",
    )
    .bind(positions[0])
    .execute(&pool)
    .await
    .unwrap();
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
    sqlx::query("UPDATE event_store.outbox SET attempt_count = -1 WHERE global_position = $1")
        .bind(positions[0])
        .execute(&pool)
        .await
        .unwrap();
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

pub(super) async fn an_insert_wakes_a_worker_that_waits_or_has_yet_to(server: Server) {
    let (pool, store) = server.fresh_pool_and_store().await;
    let outbox = Wakeups::listen(&pool, OUTBOX_CHANNEL, Duration::from_secs(60))
        .await
        .unwrap();
    let stream = order_stream();

    // Inserted before the worker waits, as while it runs a batch: the next wait returns at once.
    store
        .append(&stream, 0, &[event(&stream, 1, "{}")])
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), outbox.next())
        .await
        .expect("the insert did not wake the worker");
    assert!(
        tokio::time::timeout(Duration::from_millis(300), outbox.next())
            .await
            .is_err(),
        "the worker woke with nothing inserted"
    );

    // Inserted while the worker waits.
    let waiting =
        tokio::spawn(
            async move { tokio::time::timeout(Duration::from_secs(10), outbox.next()).await },
        );
    tokio::time::sleep(Duration::from_millis(100)).await;
    store
        .append(&stream, 1, &[event(&stream, 2, "{}")])
        .await
        .unwrap();
    assert!(
        waiting.await.unwrap().is_ok(),
        "the insert did not wake the worker"
    );

    // The delay queue's trigger notifies its own channel.
    let delays = Wakeups::listen(&pool, DELAY_QUEUE_CHANNEL, Duration::from_secs(60))
        .await
        .unwrap();
    PostgresDelayQueue::new(pool.clone())
        .schedule(&scheduled())
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), delays.next())
        .await
        .expect("scheduling did not wake the worker");
}

pub(super) async fn the_idle_interval_wakes_a_worker_nothing_notified(server: Server) {
    let pool = server.fresh_database().await;
    let wakeups = Wakeups::listen(&pool, OUTBOX_CHANNEL, Duration::from_millis(100))
        .await
        .unwrap();

    tokio::time::timeout(Duration::from_secs(5), wakeups.next())
        .await
        .expect("the idle interval did not wake the worker");
}

// ---------------------------------------------------------------------------------------------
// Support

/// The relay every check uses: C#'s retry curve with the jitter pinned at a half, so every
/// backoff instant is exact.
fn pinned(pool: PgPool) -> PostgresOutboxRelay {
    PostgresOutboxRelay::with_retry(pool, RetryPolicy::CSHARP, || 0.5)
}

fn at(time: &str) -> Timestamp {
    Timestamp::parse(&format!("2026-03-16T{time}Z")).unwrap()
}

/// Three events pending in the outbox, one stream each, and their global positions.
async fn three_pending_events(server: &Server) -> (PgPool, Vec<i64>) {
    let pool = server.fresh_database().await;
    let store = PostgresEventStore::new(pool.clone());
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

/// Every outbox row, oldest first, without the column the database derives.
async fn outbox_rows(pool: &PgPool) -> Vec<Value> {
    super::json_rows(
        pool,
        "SELECT (to_jsonb(o) - 'correlation_id')::text FROM event_store.outbox o \
         ORDER BY outbox_id",
    )
    .await
}

async fn column(pool: &PgPool, name: &str) -> Vec<Value> {
    outbox_rows(pool)
        .await
        .into_iter()
        .map(|row| row[name].clone())
        .collect()
}

fn scheduled() -> ScheduledCommand {
    let workflow = StreamId::new(WORKFLOW, TenantId::DEFAULT, Uuid::new_v4());
    ScheduledCommand {
        fire_at: at("10:00:00"),
        command_type: "TimeoutAwaitingPaymentForOrder".to_owned(),
        payload: format!(r#"{{"order_id":"{}"}}"#, Uuid::new_v4()),
        correlation_id: Uuid::new_v4(),
        causation_id: Uuid::new_v4(),
        actor_id: Uuid::new_v4(),
        service_name: "pm:order-fulfillment".to_owned(),
        idempotency_key: CommandKey::new(format!("{}:await-payment-timeout", workflow.as_str()))
            .unwrap(),
        scheduled_by: workflow,
        step: "await-payment-timeout".to_owned(),
        tenant: TenantId::DEFAULT,
    }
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
