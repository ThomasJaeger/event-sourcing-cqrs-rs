//! The delay queue's rows, as C#'s `SqlServerDelayQueue` and `SqlServerDelayQueueProcessor` write
//! them, and the read `workers --status` makes of them.
//! The shared contract proves what the queue promises; these checks prove the columns a C# host
//! and an operator read.

use std::sync::Mutex;
use std::time::Duration;

use event_store_sqlserver::{SqlServerDelayQueue, SqlServerPool, schedule_health};
use kernel::{
    BoxError, CommandKey, DelayQueue, DueCommand, DueCommands, RetryPolicy, RunDue, ScheduleHealth,
    ScheduledCommand, StreamId, StreamPrefix, TenantId, Timestamp,
};
use serde_json::{Value, json};
use uuid::Uuid;

use super::{Server, json_rows, run, run_with};

const WORKFLOW: StreamPrefix = StreamPrefix::process_manager("pm-order-fulfillment");
const ACTOR: Uuid = Uuid::from_u128(0x0a3f_0514_d51a_4699_9e3b_d311_e5c5_7036);

/// The queue every check uses: C#'s retry curve with the jitter pinned at a half, so every
/// backoff instant is exact.
pub(super) fn pinned(pool: SqlServerPool) -> SqlServerDelayQueue {
    SqlServerDelayQueue::with_retry(pool, RetryPolicy::CSHARP, || 0.5)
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
            "fire_at_utc": "2026-03-14T13:00:00.25Z",
            "command_type": "TimeoutAwaitingPaymentForOrder",
            "command_payload": command.payload,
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

// SQL Server keeps the text it is sent, so the row holds System.Text.Json's escapes only if they
// were sent.
pub(super) async fn a_scheduled_payload_is_kept_in_the_text_csharp_writes(server: Server) {
    let pool = server.fresh_database().await;
    let command = ScheduledCommand {
        payload: "{\"reason\":\"caf\u{e9} & <co>\"}".to_owned(),
        ..payment_timeout("await-payment-timeout", at("2026-03-14T13:00:00Z"))
    };

    pinned(pool.clone()).schedule(&command).await.unwrap();

    assert_eq!(
        live_rows(&pool).await[0]["command_payload"],
        r#"{"reason":"caf\u00E9 \u0026 \u003Cco\u003E"}"#
    );
}

pub(super) async fn a_command_csharp_scheduled_runs_as_it_was_scheduled(server: Server) {
    let pool = server.fresh_database().await;
    let expected = payment_timeout("await-payment-timeout", at("2026-03-14T13:00:00Z"));
    // C#'s SqlServerDelayQueue.ScheduleAsync, with the values it binds.
    run_with(
        &pool,
        "INSERT INTO event_store.delayed_commands \
             (tenant_id, fire_at_utc, command_type, command_payload, correlation_id, \
              causation_id, actor_id, service_name, idempotency_key, scheduled_by_stream_id, \
              scheduled_by_step) \
         VALUES (@P1, CONVERT(DATETIMEOFFSET, @P2), @P3, @P4, @P5, @P6, @P7, @P8, @P9, @P10, @P11)",
        &[
            &expected.tenant.as_uuid(),
            &expected.fire_at.to_string().as_str(),
            &expected.command_type.as_str(),
            &expected.payload.as_str(),
            &expected.correlation_id,
            &expected.causation_id,
            &expected.actor_id,
            &expected.service_name.as_str(),
            &expected.idempotency_key.as_str(),
            &expected.scheduled_by.as_str(),
            &expected.step.as_str(),
        ],
    )
    .await;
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
    assert_eq!(ran[0].command, expected);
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
    assert_eq!(row["dispatched_at_utc"], "2026-03-14T13:00:05.5Z");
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
    assert_eq!(row["next_attempt_at"], "2026-03-14T13:00:00.5Z");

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
            "SELECT * FROM event_store.delayed_commands_quarantine",
        )
        .await,
        [json!({
            "quarantine_id": 1,
            "delayed_command_id": id,
            "fire_at_utc": "2026-03-14T13:00:00Z",
            "command_type": "TimeoutAwaitingPaymentForOrder",
            "command_payload": command.payload,
            "correlation_id": command.correlation_id,
            "causation_id": command.causation_id,
            "actor_id": ACTOR,
            "service_name": "pm:order-fulfillment",
            "idempotency_key": command.idempotency_key.as_str(),
            "scheduled_by_stream_id": command.scheduled_by.as_str(),
            "scheduled_by_step": "await-payment-timeout",
            "attempt_count": 10,
            "final_error": "the payment gateway timed out",
            "quarantined_at": "2026-03-14T13:04:15.5Z",
            "tenant_id": command.tenant.as_uuid(),
        })]
    );
}

pub(super) async fn a_row_this_host_refuses_fails_without_holding_back_the_rest(server: Server) {
    let pool = server.fresh_database().await;
    let queue = pinned(pool.clone());
    let refused = payment_timeout("refused", at("2026-03-14T12:00:00Z"));
    queue.schedule(&refused).await.unwrap();
    run(
        &pool,
        "UPDATE event_store.delayed_commands SET scheduled_by_stream_id = 'not a stream id'",
    )
    .await;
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
    run(
        &pool,
        "UPDATE event_store.delayed_commands SET attempt_count = -1",
    )
    .await;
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

// Due is by the database's clock, so the instants here are far on either side of it.
pub(super) async fn schedule_health_counts_what_fell_due_and_waits(server: Server) {
    let pool = server.fresh_database().await;
    let queue = pinned(pool.clone());
    assert_eq!(
        health(&pool).await,
        ScheduleHealth {
            overdue: 0,
            oldest_due: None,
            quarantined: 0
        }
    );
    for (step, fire_at) in [
        ("ran", "2020-01-01T00:00:00Z"),
        ("backing off", "2021-01-01T00:00:00Z"),
    ] {
        queue
            .schedule(&payment_timeout(step, at(fire_at)))
            .await
            .unwrap();
    }
    queue
        .run_due(at("2020-06-01T00:00:00Z"), &Runs::default())
        .await
        .unwrap();
    // Backed off past the present, and still overdue since its own instant.
    queue
        .run_due(at("9000-01-01T00:00:00Z"), &Runs::failing("down"))
        .await
        .unwrap();
    let cancelled = payment_timeout("cancelled", at("2019-01-01T00:00:00Z"));
    for command in [
        &cancelled,
        &payment_timeout("overdue", at("2022-01-01T00:00:00Z")),
        &payment_timeout("not yet due", at("9000-01-01T00:00:00Z")),
    ] {
        queue.schedule(command).await.unwrap();
    }
    queue
        .cancel(&cancelled.scheduled_by, &cancelled.step, "why")
        .await
        .unwrap();

    assert_eq!(
        health(&pool).await,
        ScheduleHealth {
            overdue: 2,
            oldest_due: Some(at("2021-01-01T00:00:00Z")),
            quarantined: 0
        }
    );

    // The next failure is the tenth, so the row moves to quarantine.
    run(
        &pool,
        "UPDATE event_store.delayed_commands SET attempt_count = 9, next_attempt_at = NULL \
         WHERE scheduled_by_step = 'backing off'",
    )
    .await;
    queue
        .run_due(at("2021-06-01T00:00:00Z"), &Runs::failing("down"))
        .await
        .unwrap();
    assert_eq!(
        health(&pool).await,
        ScheduleHealth {
            overdue: 1,
            oldest_due: Some(at("2022-01-01T00:00:00Z")),
            quarantined: 1
        }
    );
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
        // C#'s compact form, which the row keeps to the byte.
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
async fn live_rows(pool: &SqlServerPool) -> Vec<Value> {
    let mut rows = json_rows(
        pool,
        "SELECT * FROM event_store.delayed_commands ORDER BY delayed_command_id",
    )
    .await;
    for row in &mut rows {
        assert!(row["scheduled_utc"].is_string(), "{row}");
        row.as_object_mut().unwrap().remove("scheduled_utc");
    }
    rows
}

async fn health(pool: &SqlServerPool) -> ScheduleHealth {
    schedule_health(pool.acquire().await.unwrap().client())
        .await
        .unwrap()
}

async fn next_attempt(pool: &SqlServerPool) -> Timestamp {
    at(live_rows(pool).await[0]["next_attempt_at"]
        .as_str()
        .unwrap())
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
