//! The delay queue over the C# reference's `delayed_commands` tables (its SQL Server migration
//! 0004), statement for statement its `SqlServerDelayQueue` and the batch its
//! `SqlServerDelayQueueProcessor` runs (ADR 0008), and the read of them its `Workers --status`
//! makes (ADR 0013). Pattern from Chapter 10.

use kernel::{
    BlankArgument, CommandKey, DelayQueue, DelayQueueError, DueCommand, DueCommands, RetryPolicy,
    RunDue, ScheduleHealth, ScheduledCommand, StreamId, TenantId, Timestamp, as_system_text_json,
};
use tiberius::Row;
use uuid::Uuid;

use crate::SqlServerPool;
use crate::pool::Client;
use crate::sql::{SqlError, column, instant, nullable_instant, offset, only_row, text};

/// The most rows one batch takes, as in C#.
const BATCH_SIZE: i32 = 100;

/// Holds scheduled commands in `event_store.delayed_commands`, so a Rust worker runs what a C#
/// host scheduled and a C# worker runs what a Rust host scheduled.
///
/// A batch is one transaction, as in C#, and `UPDLOCK, READPAST, ROWLOCK` makes the row lock the
/// claim: other workers and cancellations pass a claimed row by until the batch ends. A batch
/// that ends early, its task dropped or its process gone, rolls back and leaves every row it
/// took due again, the ones it had finished included. Running a finished command a second time
/// does nothing, because the second run finds its idempotency key completed.
#[derive(Clone, Debug)]
pub struct SqlServerDelayQueue {
    pool: SqlServerPool,
    policy: RetryPolicy,
    jitter: fn() -> f64,
}

impl SqlServerDelayQueue {
    /// A queue on C#'s retry curve, with a fresh jitter for every backoff. The pool must point
    /// at a database the migration runner has brought up to date.
    pub fn new(pool: SqlServerPool) -> Self {
        Self::with_retry(pool, RetryPolicy::CSHARP, kernel::retry::jitter)
    }

    /// A queue with its own retry curve and jitter source, so a test can pin both.
    pub fn with_retry(pool: SqlServerPool, policy: RetryPolicy, jitter: fn() -> f64) -> Self {
        Self {
            pool,
            policy,
            jitter,
        }
    }

    /// One batch on one session. On a failure the session drops with the transaction open, and
    /// SQL Server rolls it back when the session ends.
    async fn run_batch<R: RunDue>(
        &self,
        client: &mut Client,
        now: Timestamp,
        runner: &R,
    ) -> Result<usize, DelayQueueError> {
        client.begin_transaction().await.map_err(failed)?;
        let claimed = claim_due(client, now).await?;
        for row in &claimed {
            let outcome = match &row.due {
                Ok(due) => runner
                    .run(due)
                    .await
                    .map_err(|error| kernel::error_chain(&*error)),
                Err(unreadable) => Err(unreadable.clone()),
            };
            match outcome {
                Ok(()) => mark_dispatched(client, row.id, now).await?,
                Err(error) => self.record_failure(client, row, &error, now).await?,
            }
        }
        client.commit_transaction().await.map_err(failed)?;
        Ok(claimed.len())
    }

    /// Counts a failed run as C# counts it: the attempt, the error and the instant the row is
    /// due again. The failure that uses up the policy's attempts moves the row to quarantine in
    /// the same transaction.
    async fn record_failure(
        &self,
        client: &mut Client,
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
        client
            .execute(
                "UPDATE event_store.delayed_commands \
                 SET attempt_count = @P1, last_error = @P2, next_attempt_at = @P3 \
                 WHERE delayed_command_id = @P4",
                &[&attempt_count, &error, &offset(next_attempt), &claimed.id],
            )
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
        quarantine(client, claimed.id, now).await?;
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

/// Reads what the queue has let fall due with C#'s `SqlServerScheduleHealthReader` statement, for
/// `workers --status` (ADR 0013). It claims no row and takes no lock. Due is by the database's
/// clock, as the queue's runs judge it.
pub async fn schedule_health(client: &mut Client) -> Result<ScheduleHealth, SqlError> {
    // A command waiting out a retry still counts from its first due time: the backoff is the
    // queue failing to run it, not the command falling due later.
    let rows = client
        .simple_query(
            "SELECT COUNT_BIG(*), MIN(fire_at_utc), \
                    (SELECT COUNT_BIG(*) FROM event_store.delayed_commands_quarantine) \
             FROM event_store.delayed_commands \
             WHERE dispatched_at_utc IS NULL AND cancelled_at_utc IS NULL \
               AND fire_at_utc <= SYSUTCDATETIME()",
        )
        .await?
        .into_first_result()
        .await?;
    let row = only_row(rows)?;
    Ok(ScheduleHealth {
        overdue: column(&row, 0)?,
        oldest_due: nullable_instant(&row, 1)?,
        quarantined: column(&row, 2)?,
    })
}

impl DelayQueue for SqlServerDelayQueue {
    async fn schedule(&self, command: &ScheduledCommand) -> Result<(), DelayQueueError> {
        BlankArgument::check("step", &command.step)?;
        // SQL Server keeps the text it is sent, so the text must be the text C# sends.
        let payload = as_system_text_json(&command.payload);
        let mut session = self.pool.acquire().await.map_err(failed)?;
        session
            .client()
            .execute(
                "INSERT INTO event_store.delayed_commands \
                     (tenant_id, fire_at_utc, command_type, command_payload, correlation_id, \
                      causation_id, actor_id, service_name, idempotency_key, \
                      scheduled_by_stream_id, scheduled_by_step) \
                 VALUES (@P1, @P2, @P3, @P4, @P5, @P6, @P7, @P8, @P9, @P10, @P11)",
                &[
                    &command.tenant.as_uuid(),
                    &offset(command.fire_at),
                    &command.command_type.as_str(),
                    &payload.as_str(),
                    &command.correlation_id,
                    &command.causation_id,
                    &command.actor_id,
                    &command.service_name.as_str(),
                    &command.idempotency_key.as_str(),
                    &command.scheduled_by.as_str(),
                    &command.step.as_str(),
                ],
            )
            .await
            .map_err(failed)?;
        session.release();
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
        let mut session = self.pool.acquire().await.map_err(failed)?;
        // READPAST passes a row a running batch holds, so a command is never cancelled from
        // under its own run.
        let cancelled = session
            .client()
            .execute(
                "UPDATE dc \
                 SET cancelled_at_utc = SYSUTCDATETIME(), cancellation_reason = @P1 \
                 FROM event_store.delayed_commands AS dc WITH (UPDLOCK, READPAST, ROWLOCK) \
                 WHERE dc.scheduled_by_stream_id = \
                         CONVERT(VARCHAR(8000), @P2 COLLATE Latin1_General_100_CI_AS_SC_UTF8) \
                   AND dc.scheduled_by_step = \
                         CONVERT(VARCHAR(8000), @P3 COLLATE Latin1_General_100_CI_AS_SC_UTF8) \
                   AND dc.dispatched_at_utc IS NULL \
                   AND dc.cancelled_at_utc IS NULL",
                &[&reason, &scheduled_by.as_str(), &step],
            )
            .await
            .map_err(failed)?;
        session.release();
        Ok(cancelled.total() > 0)
    }
}

impl DueCommands for SqlServerDelayQueue {
    async fn run_due<R: RunDue>(
        &self,
        now: Timestamp,
        runner: &R,
    ) -> Result<usize, DelayQueueError> {
        let mut session = self.pool.acquire().await.map_err(failed)?;
        let taken = self.run_batch(session.client(), now, runner).await?;
        session.release();
        Ok(taken)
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
    // The columns in claim_due's order.
    fn read(row: &Row) -> Result<Self, DelayQueueError> {
        let id: i64 = column(row, 0).map_err(failed)?;
        let fire_at = instant(row, 1).map_err(failed)?;
        let command_type = text(row, 2).map_err(failed)?;
        let payload = text(row, 3).map_err(failed)?;
        let correlation_id: Uuid = column(row, 4).map_err(failed)?;
        let causation_id: Uuid = column(row, 5).map_err(failed)?;
        let actor_id: Uuid = column(row, 6).map_err(failed)?;
        let service_name = text(row, 7).map_err(failed)?;
        let key = text(row, 8).map_err(failed)?;
        let scheduled_by: &str = column(row, 9).map_err(failed)?;
        let step = text(row, 10).map_err(failed)?;
        let attempt_count: i32 = column(row, 11).map_err(failed)?;
        let tenant: Uuid = column(row, 12).map_err(failed)?;

        let due = checked(attempt_count, key, scheduled_by, tenant).map(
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

async fn claim_due(client: &mut Client, now: Timestamp) -> Result<Vec<Claimed>, DelayQueueError> {
    let rows = async {
        client
            .query(
                "SELECT TOP (@P1) delayed_command_id, fire_at_utc, command_type, \
                        command_payload, correlation_id, causation_id, actor_id, service_name, \
                        idempotency_key, scheduled_by_stream_id, scheduled_by_step, \
                        attempt_count, tenant_id \
                 FROM event_store.delayed_commands WITH (UPDLOCK, READPAST, ROWLOCK) \
                 WHERE fire_at_utc <= @P2 \
                   AND dispatched_at_utc IS NULL \
                   AND cancelled_at_utc IS NULL \
                   AND (next_attempt_at IS NULL OR next_attempt_at <= @P2) \
                 ORDER BY fire_at_utc, delayed_command_id",
                &[&BATCH_SIZE, &offset(now)],
            )
            .await?
            .into_first_result()
            .await
    }
    .await
    .map_err(failed)?;
    rows.iter().map(Claimed::read).collect()
}

async fn mark_dispatched(
    client: &mut Client,
    id: i64,
    now: Timestamp,
) -> Result<(), DelayQueueError> {
    client
        .execute(
            "UPDATE event_store.delayed_commands SET dispatched_at_utc = @P1 \
             WHERE delayed_command_id = @P2",
            &[&offset(now), &id],
        )
        .await
        .map_err(failed)?;
    Ok(())
}

// One statement moves the row, so the quarantine holds the error the failure just recorded. T-SQL
// has no data-modifying CTE; DELETE ... OUTPUT ... INTO is its counterpart.
async fn quarantine(client: &mut Client, id: i64, now: Timestamp) -> Result<(), DelayQueueError> {
    client
        .execute(
            "DELETE FROM event_store.delayed_commands \
             OUTPUT DELETED.delayed_command_id, DELETED.tenant_id, DELETED.fire_at_utc, \
                    DELETED.command_type, DELETED.command_payload, DELETED.correlation_id, \
                    DELETED.causation_id, DELETED.actor_id, DELETED.service_name, \
                    DELETED.idempotency_key, DELETED.scheduled_by_stream_id, \
                    DELETED.scheduled_by_step, DELETED.attempt_count, DELETED.last_error, @P2 \
               INTO event_store.delayed_commands_quarantine \
                    (delayed_command_id, tenant_id, fire_at_utc, command_type, command_payload, \
                     correlation_id, causation_id, actor_id, service_name, idempotency_key, \
                     scheduled_by_stream_id, scheduled_by_step, attempt_count, final_error, \
                     quarantined_at) \
             WHERE delayed_command_id = @P1",
            &[&id, &offset(now)],
        )
        .await
        .map_err(failed)?;
    Ok(())
}

fn failed(error: impl Into<SqlError>) -> DelayQueueError {
    DelayQueueError(Box::new(error.into()))
}
