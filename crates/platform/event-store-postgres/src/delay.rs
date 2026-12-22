//! The delay queue over the C# reference's `delayed_commands` tables (its migrations 0008 and
//! 0020), statement for statement its `PostgresDelayQueue` and the batch its
//! `DelayQueueProcessor` runs (ADR 0008), and the read of them its `Workers --status` makes
//! (ADR 0013). Pattern from Chapter 10.

use kernel::{
    BlankArgument, CommandKey, DelayQueue, DelayQueueError, DueCommand, DueCommands, RetryPolicy,
    RunDue, ScheduleHealth, ScheduledCommand, StreamId, TenantId, Timestamp,
};
use sqlx::postgres::{PgExecutor, PgPool, PgRow};
use sqlx::{PgConnection, Row as _};
use uuid::Uuid;

use crate::Timestamptz;

/// The most rows one batch takes, as in C#.
const BATCH_SIZE: i32 = 100;

/// Holds scheduled commands in `event_store.delayed_commands`, so a Rust worker runs what a C#
/// host scheduled and a C# worker runs what a Rust host scheduled.
///
/// A batch is one transaction, as in C#, and `FOR UPDATE SKIP LOCKED` makes the row lock the
/// claim: other workers and cancellations pass a claimed row by until the batch ends. A batch
/// that ends early, its task dropped or its process gone, rolls back and leaves every row it
/// took due again, the ones it had finished included. Running a finished command a second time
/// does nothing, because the second run finds its idempotency key completed.
#[derive(Clone, Debug)]
pub struct PostgresDelayQueue {
    pool: PgPool,
    policy: RetryPolicy,
    jitter: fn() -> f64,
}

impl PostgresDelayQueue {
    /// A queue on C#'s retry curve, with a fresh jitter for every backoff. The pool must point
    /// at a database the migration runner has brought up to date.
    pub fn new(pool: PgPool) -> Self {
        Self::with_retry(pool, RetryPolicy::CSHARP, kernel::retry::jitter)
    }

    /// A queue with its own retry curve and jitter source, so a test can pin both.
    pub fn with_retry(pool: PgPool, policy: RetryPolicy, jitter: fn() -> f64) -> Self {
        Self {
            pool,
            policy,
            jitter,
        }
    }

    /// Counts a failed run as C# counts it: the attempt, the error and the instant the row is
    /// due again. The failure that uses up the policy's attempts moves the row to quarantine in
    /// the same transaction.
    async fn record_failure(
        &self,
        batch: &mut PgConnection,
        claimed: &Claimed,
        error: &str,
        now: Timestamp,
    ) -> Result<(), DelayQueueError> {
        // A negative count was refused when the row was read; counting starts again from zero.
        let attempt_count = claimed.attempt_count.max(0).saturating_add(1);
        // At least one, so its magnitude is its value.
        let attempts = attempt_count.unsigned_abs();
        let next_attempt = self
            .policy
            .next_attempt(attempts, now, (self.jitter)())
            .map_err(|error| DelayQueueError(Box::new(error)))?;
        sqlx::query(
            "UPDATE event_store.delayed_commands \
             SET attempt_count = $1, last_error = $2, next_attempt_at = $3 \
             WHERE delayed_command_id = $4",
        )
        .bind(attempt_count)
        .bind(error)
        .bind(Timestamptz(next_attempt))
        .bind(claimed.id)
        .execute(&mut *batch)
        .await
        .map_err(failed)?;
        if !self.policy.gives_up_after(attempts) {
            tracing::warn!(
                delayed_command_id = claimed.id,
                command_type = %claimed.command_type,
                attempt_count,
                next_attempt_at = %next_attempt,
                error,
                "a delayed command failed; it runs again after the backoff",
            );
            return Ok(());
        }
        quarantine(batch, claimed.id, now).await?;
        tracing::error!(
            delayed_command_id = claimed.id,
            command_type = %claimed.command_type,
            attempt_count,
            error,
            "a delayed command moved to quarantine; it waits for an operator",
        );
        Ok(())
    }
}

/// Reads what the queue has let fall due with C#'s `PostgresScheduleHealthReader` statement, for
/// `workers --status` (ADR 0013), on a pool or one connection. It claims no row and takes no
/// lock. Due is by the database's clock, as the queue's runs judge it.
pub async fn schedule_health<'e>(
    executor: impl PgExecutor<'e>,
) -> Result<ScheduleHealth, sqlx::Error> {
    // A command waiting out a retry still counts from its first due time: the backoff is the
    // queue failing to run it, not the command falling due later.
    let (overdue, oldest_due, quarantined): (i64, Option<Timestamptz>, i64) = sqlx::query_as(
        "SELECT count(*), min(fire_at_utc), \
                (SELECT count(*) FROM event_store.delayed_commands_quarantine) \
         FROM event_store.delayed_commands \
         WHERE dispatched_at_utc IS NULL AND cancelled_at_utc IS NULL \
           AND fire_at_utc <= now()",
    )
    .fetch_one(executor)
    .await?;
    Ok(ScheduleHealth {
        overdue,
        oldest_due: oldest_due.map(|Timestamptz(instant)| instant),
        quarantined,
    })
}

impl DelayQueue for PostgresDelayQueue {
    async fn schedule(&self, command: &ScheduledCommand) -> Result<(), DelayQueueError> {
        BlankArgument::check("step", &command.step)?;
        sqlx::query(
            "INSERT INTO event_store.delayed_commands \
                 (fire_at_utc, command_type, command_payload, correlation_id, causation_id, \
                  actor_id, service_name, idempotency_key, scheduled_by_stream_id, \
                  scheduled_by_step, tenant_id) \
             VALUES ($1, $2, $3::jsonb, $4, $5, $6, $7, $8, $9, $10, $11)",
        )
        .bind(Timestamptz(command.fire_at))
        .bind(&command.command_type)
        .bind(&command.payload)
        .bind(command.correlation_id)
        .bind(command.causation_id)
        .bind(command.actor_id)
        .bind(&command.service_name)
        .bind(command.idempotency_key.as_str())
        .bind(command.scheduled_by.as_str())
        .bind(&command.step)
        .bind(command.tenant.as_uuid())
        .execute(&self.pool)
        .await
        .map_err(failed)?;
        Ok(())
    }

    async fn cancel(
        &self,
        scheduled_by: &StreamId,
        step: &str,
        reason: &str,
    ) -> Result<bool, DelayQueueError> {
        BlankArgument::check("step", step)?;
        BlankArgument::check("reason", reason)?;
        // The inner SELECT skips a row a running batch holds, so a command is never cancelled
        // from under its own run.
        let cancelled = sqlx::query(
            "UPDATE event_store.delayed_commands \
             SET cancelled_at_utc = now(), cancellation_reason = $1 \
             WHERE delayed_command_id IN ( \
                 SELECT delayed_command_id FROM event_store.delayed_commands \
                 WHERE scheduled_by_stream_id = $2 AND scheduled_by_step = $3 \
                   AND dispatched_at_utc IS NULL AND cancelled_at_utc IS NULL \
                 FOR UPDATE SKIP LOCKED)",
        )
        .bind(reason)
        .bind(scheduled_by.as_str())
        .bind(step)
        .execute(&self.pool)
        .await
        .map_err(failed)?
        .rows_affected();
        Ok(cancelled > 0)
    }
}

impl DueCommands for PostgresDelayQueue {
    async fn run_due<R: RunDue>(
        &self,
        now: Timestamp,
        runner: &R,
    ) -> Result<usize, DelayQueueError> {
        let mut batch = self.pool.begin().await.map_err(failed)?;
        let claimed = claim_due(&mut batch, now).await?;
        for row in &claimed {
            let outcome = match &row.due {
                Ok(due) => runner
                    .run(due)
                    .await
                    .map_err(|error| kernel::error_chain(&*error)),
                Err(unreadable) => Err(unreadable.clone()),
            };
            match outcome {
                Ok(()) => mark_dispatched(&mut batch, row.id, now).await?,
                Err(error) => self.record_failure(&mut batch, row, &error, now).await?,
            }
        }
        batch.commit().await.map_err(failed)?;
        Ok(claimed.len())
    }
}

/// A row a batch took.
///
/// A row holding a value this host refuses, such as a stream id that does not parse, is still
/// taken. Its run fails with the reason, so it backs off and reaches quarantine, where an
/// operator reads why, and every batch after it still runs the rows behind it.
struct Claimed {
    id: i64,
    command_type: String,
    attempt_count: i32,
    due: Result<DueCommand, String>,
}

impl Claimed {
    fn read(row: &PgRow) -> Result<Self, DelayQueueError> {
        let id: i64 = row.try_get("delayed_command_id").map_err(failed)?;
        let attempt_count: i32 = row.try_get("attempt_count").map_err(failed)?;
        let key: String = row.try_get("idempotency_key").map_err(failed)?;
        let scheduled_by: String = row.try_get("scheduled_by_stream_id").map_err(failed)?;
        let tenant: Uuid = row.try_get("tenant_id").map_err(failed)?;
        let Timestamptz(fire_at) = row.try_get("fire_at_utc").map_err(failed)?;
        let command_type: String = row.try_get("command_type").map_err(failed)?;
        let payload: String = row.try_get("command_payload").map_err(failed)?;
        let correlation_id: Uuid = row.try_get("correlation_id").map_err(failed)?;
        let causation_id: Uuid = row.try_get("causation_id").map_err(failed)?;
        let actor_id: Uuid = row.try_get("actor_id").map_err(failed)?;
        let service_name: String = row.try_get("service_name").map_err(failed)?;
        let step: String = row.try_get("scheduled_by_step").map_err(failed)?;

        let due = checked(attempt_count, key, &scheduled_by, tenant).map(
            |(attempts, idempotency_key, scheduled_by, tenant)| DueCommand {
                id,
                attempts,
                command: ScheduledCommand {
                    fire_at,
                    command_type: command_type.clone(),
                    payload,
                    correlation_id,
                    causation_id,
                    actor_id,
                    service_name,
                    idempotency_key,
                    scheduled_by,
                    step,
                    tenant,
                },
            },
        );
        Ok(Self {
            id,
            command_type,
            attempt_count,
            due,
        })
    }
}

/// The values a host checks before it trusts them. A C# host writes only values that pass, so a
/// refusal means a row written by hand or by a writer this host does not know.
fn checked(
    attempt_count: i32,
    key: String,
    scheduled_by: &str,
    tenant: Uuid,
) -> Result<(u32, CommandKey, StreamId, TenantId), String> {
    let refused = |column: &str, error: &dyn std::fmt::Display| {
        format!("the delayed command's {column} is refused: {error}")
    };
    // Only a failed run writes the count, one more than it was, from a default of zero.
    let attempts = u32::try_from(attempt_count)
        .map_err(|_| refused("attempt_count", &format!("{attempt_count} is negative")))?;
    let key = CommandKey::new(key).map_err(|error| refused("idempotency_key", &error))?;
    let scheduled_by =
        StreamId::parse(scheduled_by).map_err(|error| refused("scheduled_by_stream_id", &error))?;
    let tenant = TenantId::new(tenant).map_err(|error| refused("tenant_id", &error))?;
    Ok((attempts, key, scheduled_by, tenant))
}

async fn claim_due(
    batch: &mut PgConnection,
    now: Timestamp,
) -> Result<Vec<Claimed>, DelayQueueError> {
    let rows = sqlx::query(
        "SELECT delayed_command_id, fire_at_utc, command_type, \
                command_payload::text AS command_payload, correlation_id, causation_id, \
                actor_id, service_name, idempotency_key, scheduled_by_stream_id, \
                scheduled_by_step, attempt_count, tenant_id \
         FROM event_store.delayed_commands \
         WHERE fire_at_utc <= $1 \
           AND dispatched_at_utc IS NULL \
           AND cancelled_at_utc IS NULL \
           AND (next_attempt_at IS NULL OR next_attempt_at <= $1) \
         ORDER BY fire_at_utc, delayed_command_id \
         LIMIT $2 \
         FOR UPDATE SKIP LOCKED",
    )
    .bind(Timestamptz(now))
    .bind(BATCH_SIZE)
    .fetch_all(&mut *batch)
    .await
    .map_err(failed)?;
    rows.iter().map(Claimed::read).collect()
}

async fn mark_dispatched(
    batch: &mut PgConnection,
    id: i64,
    now: Timestamp,
) -> Result<(), DelayQueueError> {
    sqlx::query(
        "UPDATE event_store.delayed_commands SET dispatched_at_utc = $1 \
         WHERE delayed_command_id = $2",
    )
    .bind(Timestamptz(now))
    .bind(id)
    .execute(batch)
    .await
    .map_err(failed)?;
    Ok(())
}

// One statement moves the row, so the quarantine holds the error the failure just recorded.
async fn quarantine(
    batch: &mut PgConnection,
    id: i64,
    now: Timestamp,
) -> Result<(), DelayQueueError> {
    sqlx::query(
        "WITH moved AS ( \
             DELETE FROM event_store.delayed_commands \
             WHERE delayed_command_id = $1 \
             RETURNING delayed_command_id, fire_at_utc, command_type, command_payload, \
                       correlation_id, causation_id, actor_id, service_name, idempotency_key, \
                       scheduled_by_stream_id, scheduled_by_step, attempt_count, last_error, \
                       tenant_id) \
         INSERT INTO event_store.delayed_commands_quarantine \
             (delayed_command_id, fire_at_utc, command_type, command_payload, correlation_id, \
              causation_id, actor_id, service_name, idempotency_key, scheduled_by_stream_id, \
              scheduled_by_step, attempt_count, final_error, quarantined_at, tenant_id) \
         SELECT delayed_command_id, fire_at_utc, command_type, command_payload, correlation_id, \
                causation_id, actor_id, service_name, idempotency_key, scheduled_by_stream_id, \
                scheduled_by_step, attempt_count, last_error, $2, tenant_id \
         FROM moved",
    )
    .bind(id)
    .bind(Timestamptz(now))
    .execute(batch)
    .await
    .map_err(failed)?;
    Ok(())
}

fn failed(error: sqlx::Error) -> DelayQueueError {
    DelayQueueError(Box::new(error))
}
