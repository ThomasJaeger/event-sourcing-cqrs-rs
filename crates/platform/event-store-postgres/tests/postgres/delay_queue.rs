//! The delay queue's rows, as C#'s `PostgresDelayQueue` and `DelayQueueProcessor` write them.
//! The shared contract proves what the queue promises; these checks prove the columns a C# host
//! and an operator read.

use std::sync::Mutex;
use std::time::Duration;

use event_store_postgres::{PostgresDelayQueue, Timestamptz};
use kernel::{
    BoxError, CommandKey, DelayQueue, DueCommand, DueCommands, RetryPolicy, RunDue,
    ScheduledCommand, StreamId, StreamPrefix, TenantId, Timestamp,
};
use serde_json::{Value, json};
use sqlx::postgres::PgPool;
use uuid::Uuid;

use super::{Server, json_rows};

const WORKFLOW: StreamPrefix = StreamPrefix::process_manager("pm-order-fulfillment");
const ACTOR: Uuid = Uuid::from_u128(0x0a3f_0514_d51a_4699_9e3b_d311_e5c5_7036);

/// The queue every check uses: C#'s retry curve with the jitter pinned at a half, so every
/// backoff instant is exact.
pub(super) fn pinned(pool: PgPool) -> PostgresDelayQueue {
    PostgresDelayQueue::with_retry(pool, RetryPolicy::CSHARP, || 0.5)
}

pub(super) async fn a_scheduled_command_is_the_row_csharp_writes(server: Server) {
    let pool = server.fresh_database().await;
    let command = payment_timeout("await-payment-timeout", at("2026-03-14T13:00:00.25Z"));

    pinned(pool.clone()).schedule(&command).await.unwrap();

    assert_eq!(
        live_rows(&pool).await,
        [json!({
            // The first row of a fresh database.
            "delayed_command_id": 1,
            "fire_at_utc": "2026-03-14T13:00:00.25+00:00",
            "command_type": "TimeoutAwaitingPaymentForOrder",
            "command_payload": serde_json::from_str::<Value>(&command.payload).unwrap(),
            "correlation_id": command.correlation_id,
            "causation_id": command.causation_id,
            "actor_id": ACTOR,
            "service_name": "pm:order-fulfillment",
            "idempotency_key": command.idempotency_key.as_str(),
            "scheduled_by_stream_id": command.scheduled_by.as_str(),
            "scheduled_by_step": "await-payment-timeout",
            "tenant_id": command.tenant.as_uuid(),
            "attempt_count": 0,
            "last_error": null,
            "next_attempt_at": null,
            "dispatched_at_utc": null,
            "cancelled_at_utc": null,
            "cancellation_reason": null,
        })]
    );
}

pub(super) async fn a_command_csharp_scheduled_runs_as_it_was_scheduled(server: Server) {
    let pool = server.fresh_database().await;
    let expected = payment_timeout("await-payment-timeout", at("2026-03-14T13:00:00Z"));
    // C#'s PostgresDelayQueue.ScheduleAsync, with the values it binds.
    sqlx::query(
        "INSERT INTO event_store.delayed_commands \
             (fire_at_utc, command_type, command_payload, correlation_id, causation_id, \
              actor_id, service_name, idempotency_key, scheduled_by_stream_id, \
              scheduled_by_step, tenant_id) \
         VALUES ($1, $2, $3::jsonb, $4, $5, $6, $7, $8, $9, $10, $11)",
    )
    .bind(Timestamptz(expected.fire_at))
    .bind(&expected.command_type)
    .bind(&expected.payload)
    .bind(expected.correlation_id)
    .bind(expected.causation_id)
    .bind(expected.actor_id)
    .bind(&expected.service_name)
    .bind(expected.idempotency_key.as_str())
    .bind(expected.scheduled_by.as_str())
    .bind(&expected.step)
    .bind(expected.tenant.as_uuid())
    .execute(&pool)
    .await
    .unwrap();
    let runs = Runs::default();

    assert_eq!(
        pinned(pool)
            .run_due(at("2026-03-14T13:00:00Z"), &runs)
            .await
            .unwrap(),
        1
    );

    let ran = runs.ran();
    assert_eq!(ran.len(), 1);
    assert_eq!(ran[0].attempts, 0);
    let mut command = ran[0].command.clone();
    // jsonb keeps the object, not the text, so the payload compares as JSON.
    assert_eq!(
        serde_json::from_str::<Value>(&command.payload).unwrap(),
        serde_json::from_str::<Value>(&expected.payload).unwrap()
    );
    command.payload.clone_from(&expected.payload);
    assert_eq!(command, expected);
}

pub(super) async fn a_command_that_ran_records_the_instant_it_ran(server: Server) {
    let pool = server.fresh_database().await;
    let queue = pinned(pool.clone());
    queue
        .schedule(&payment_timeout("a", at("2026-03-14T13:00:00Z")))
        .await
        .unwrap();

    queue
        .run_due(at("2026-03-14T13:00:05.5Z"), &Runs::default())
        .await
        .unwrap();

    let row = &live_rows(&pool).await[0];
    assert_eq!(row["dispatched_at_utc"], "2026-03-14T13:00:05.5+00:00");
    assert_eq!(row["attempt_count"], 0);
    assert_eq!(row["cancelled_at_utc"], Value::Null);
}

pub(super) async fn a_cancelled_command_keeps_why_it_was_cancelled(server: Server) {
    let pool = server.fresh_database().await;
    let queue = pinned(pool.clone());
    let command = payment_timeout("await-payment-timeout", at("2026-03-14T13:00:00Z"));
    queue.schedule(&command).await.unwrap();

    assert!(
        queue
            .cancel(&command.scheduled_by, &command.step, "Payment authorized.")
            .await
            .unwrap()
    );

    let row = &live_rows(&pool).await[0];
    assert_eq!(row["cancellation_reason"], "Payment authorized.");
    assert!(row["cancelled_at_utc"].is_string(), "{row}");
    assert_eq!(row["dispatched_at_utc"], Value::Null);
}

pub(super) async fn failures_back_off_and_end_in_quarantine_as_csharp_records_them(server: Server) {
    let pool = server.fresh_database().await;
    let queue = pinned(pool.clone());
    let command = payment_timeout("await-payment-timeout", at("2026-03-14T13:00:00Z"));
    queue.schedule(&command).await.unwrap();
    let id = live_rows(&pool).await[0]["delayed_command_id"].clone();
    let failing = Runs::failing("the payment gateway timed out");

    queue
        .run_due(at("2026-03-14T13:00:00Z"), &failing)
        .await
        .unwrap();

    let row = &live_rows(&pool).await[0];
    assert_eq!(row["attempt_count"], 1);
    assert_eq!(row["last_error"], "the payment gateway timed out");
    // Half of the first second's wait.
    assert_eq!(row["next_attempt_at"], "2026-03-14T13:00:00.5+00:00");

    // Nine more failures, each at the instant the last one set: 0.5 + 1 + 2 + ... + 128 seconds.
    let mut last_run = at("2026-03-14T13:00:00Z");
    for _ in 2..=10 {
        last_run = next_attempt(&pool).await;
        queue.run_due(last_run, &failing).await.unwrap();
    }

    assert_eq!(last_run, at("2026-03-14T13:04:15.5Z"));
    assert!(live_rows(&pool).await.is_empty());
    assert_eq!(
        json_rows(
            &pool,
            "SELECT (to_jsonb(q) - 'quarantine_id')::text \
             FROM event_store.delayed_commands_quarantine q",
        )
        .await,
        [json!({
            "delayed_command_id": id,
            "fire_at_utc": "2026-03-14T13:00:00+00:00",
            "command_type": "TimeoutAwaitingPaymentForOrder",
            "command_payload": serde_json::from_str::<Value>(&command.payload).unwrap(),
            "correlation_id": command.correlation_id,
            "causation_id": command.causation_id,
            "actor_id": ACTOR,
            "service_name": "pm:order-fulfillment",
            "idempotency_key": command.idempotency_key.as_str(),
            "scheduled_by_stream_id": command.scheduled_by.as_str(),
            "scheduled_by_step": "await-payment-timeout",
            "attempt_count": 10,
            "final_error": "the payment gateway timed out",
            "quarantined_at": "2026-03-14T13:04:15.5+00:00",
            "tenant_id": command.tenant.as_uuid(),
        })]
    );
}

pub(super) async fn a_row_this_host_refuses_fails_without_holding_back_the_rest(server: Server) {
    let pool = server.fresh_database().await;
    let queue = pinned(pool.clone());
    let refused = payment_timeout("refused", at("2026-03-14T12:00:00Z"));
    queue.schedule(&refused).await.unwrap();
    sqlx::query(
        "UPDATE event_store.delayed_commands SET scheduled_by_stream_id = 'not a stream id'",
    )
    .execute(&pool)
    .await
    .unwrap();
    queue
        .schedule(&payment_timeout("readable", at("2026-03-14T12:30:00Z")))
        .await
        .unwrap();
    let runs = Runs::default();

    let taken = queue
        .run_due(at("2026-03-14T13:00:00Z"), &runs)
        .await
        .unwrap();

    assert_eq!(taken, 2);
    assert_eq!(runs.steps(), ["readable"]);
    let rows = live_rows(&pool).await;
    assert_eq!(rows[0]["scheduled_by_step"], "refused");
    assert_eq!(rows[0]["attempt_count"], 1);
    assert_eq!(rows[0]["dispatched_at_utc"], Value::Null);
    let error = rows[0]["last_error"].as_str().unwrap();
    assert!(
        error.contains("scheduled_by_stream_id is refused") && error.contains("not a stream id"),
        "{error}"
    );
    assert!(rows[1]["dispatched_at_utc"].is_string());
}

pub(super) async fn a_negative_attempt_count_fails_once_in_its_place(server: Server) {
    let pool = server.fresh_database().await;
    let queue = pinned(pool.clone());
    queue
        .schedule(&payment_timeout("miscounted", at("2026-03-14T12:00:00Z")))
        .await
        .unwrap();
    sqlx::query("UPDATE event_store.delayed_commands SET attempt_count = -1")
        .execute(&pool)
        .await
        .unwrap();
    queue
        .schedule(&payment_timeout("counted", at("2026-03-14T12:30:00Z")))
        .await
        .unwrap();
    let runs = Runs::default();

    let taken = queue
        .run_due(at("2026-03-14T13:00:00Z"), &runs)
        .await
        .unwrap();

    assert_eq!(taken, 2);
    assert_eq!(runs.steps(), ["counted"]);
    let rows = live_rows(&pool).await;
    assert_eq!(rows[0]["attempt_count"], 1);
    let error = rows[0]["last_error"].as_str().unwrap();
    assert!(
        error.contains("attempt_count is refused: -1 is negative"),
        "{error}"
    );
    // Counted again from zero, the command backs off as a first failure does, then runs.
    let again = Runs::default();
    let taken = queue
        .run_due(at("2026-03-14T13:00:00.5Z"), &again)
        .await
        .unwrap();
    assert_eq!(taken, 1);
    assert_eq!(again.steps(), ["miscounted"]);
}

pub(super) async fn a_batch_cut_short_runs_again_what_it_had_finished(server: Server) {
    let queue = pinned(server.fresh_database().await);
    for step in ["a", "b"] {
        queue
            .schedule(&payment_timeout(step, at("2026-03-14T12:00:00Z")))
            .await
            .unwrap();
    }
    let stalled = Runs {
        stalling: Some("b"),
        ..Runs::default()
    };

    let cut_short = tokio::time::timeout(
        Duration::from_millis(200),
        queue.run_due(at("2026-03-14T12:00:00Z"), &stalled),
    )
    .await;

    assert!(cut_short.is_err(), "the stalled batch finished");
    assert_eq!(stalled.steps(), ["a"]);
    // The rollback undoes the mark that `a` ran, so `a` runs again; its key makes that a no-op
    // in the host. The rollback trails the cut by a moment.
    let next_worker = Runs::default();
    for _ in 0..100 {
        queue
            .run_due(at("2026-03-14T12:00:00Z"), &next_worker)
            .await
            .unwrap();
        if next_worker.steps().len() == 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(next_worker.steps(), ["a", "b"]);
}

// ---------------------------------------------------------------------------------------------
// Support

fn at(text: &str) -> Timestamp {
    Timestamp::parse(text).unwrap()
}

/// A payment timeout a fulfillment workflow in its own tenant scheduled at `step`.
fn payment_timeout(step: &str, fire_at: Timestamp) -> ScheduledCommand {
    let tenant = TenantId::new(Uuid::new_v4()).unwrap();
    let workflow = StreamId::new(WORKFLOW, tenant, Uuid::new_v4());
    ScheduledCommand {
        fire_at,
        command_type: "TimeoutAwaitingPaymentForOrder".to_owned(),
        // C#'s compact form, which jsonb hands back with spaces.
        payload: format!(r#"{{"order_id":"{}"}}"#, Uuid::new_v4()),
        correlation_id: Uuid::new_v4(),
        causation_id: Uuid::new_v4(),
        actor_id: ACTOR,
        service_name: "pm:order-fulfillment".to_owned(),
        idempotency_key: CommandKey::new(format!("{}:{step}", workflow.as_str())).unwrap(),
        scheduled_by: workflow,
        step: step.to_owned(),
        tenant,
    }
}

/// Every row the live table holds, oldest first, without the column the database stamps.
async fn live_rows(pool: &PgPool) -> Vec<Value> {
    json_rows(
        pool,
        "SELECT (to_jsonb(d) - 'scheduled_utc')::text FROM event_store.delayed_commands d \
         ORDER BY delayed_command_id",
    )
    .await
}

async fn next_attempt(pool: &PgPool) -> Timestamp {
    let Timestamptz(next) =
        sqlx::query_scalar("SELECT next_attempt_at FROM event_store.delayed_commands")
            .fetch_one(pool)
            .await
            .unwrap();
    next
}

/// A runner that records each command, and fails every run or stalls on one step when told to.
#[derive(Default)]
struct Runs {
    ran: Mutex<Vec<DueCommand>>,
    failure: Option<&'static str>,
    stalling: Option<&'static str>,
}

impl Runs {
    fn failing(failure: &'static str) -> Self {
        Self {
            failure: Some(failure),
            ..Self::default()
        }
    }

    fn ran(&self) -> Vec<DueCommand> {
        self.ran.lock().unwrap().clone()
    }

    fn steps(&self) -> Vec<String> {
        self.ran().into_iter().map(|due| due.command.step).collect()
    }
}

impl RunDue for Runs {
    async fn run(&self, due: &DueCommand) -> Result<(), BoxError> {
        if self.stalling == Some(due.command.step.as_str()) {
            std::future::pending::<()>().await;
        }
        self.ran.lock().unwrap().push(due.clone());
        match self.failure {
            Some(failure) => Err(failure.into()),
            None => Ok(()),
        }
    }
}
