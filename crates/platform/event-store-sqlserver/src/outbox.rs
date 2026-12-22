//! The outbox relay over the C# reference's `outbox` tables (its SQL Server migrations 0002, 0005
//! and 0009), statement for statement its `SqlServerOutboxProcessor` (ADR 0008), and the read of
//! them its `Workers --status` makes (ADR 0013). Pattern from Chapter 8.

use kernel::{
    BoxError, DispatchHealth, EventBus, EventMetadata, RelayedEvent, RetryPolicy, Timestamp,
};
use tiberius::Row;

use crate::SqlServerPool;
use crate::pool::Client;
use crate::sql::{SqlError, column, instant, nullable, nullable_instant, offset, only_row, text};

/// The `sp_getapplock` resource a relay holds for its batch: C#'s, so one lane relays at a time
/// across every worker, Rust or C#.
pub const RELAY_LOCK_RESOURCE: &str = "event-store-outbox-dispatch";

/// The most rows one batch offers, as in C#.
const BATCH_SIZE: i32 = 100;

/// Relays the outbox to a host's in-process bus, oldest row first, in one lane across every
/// worker.
///
/// A read model keeps one checkpoint over the whole log, so no event may overtake another. A
/// batch is one transaction holding C#'s transaction-scoped application lock, and it stops at the
/// first event the bus refuses. That event is offered again after the policy's backoff and holds
/// back everything after it. After the policy's last attempt it moves to quarantine, where it
/// still holds them back until an operator acts: a quarantined event is a barrier, never
/// permission to lose it. A batch that ends early rolls back and leaves its rows pending, the
/// ones the bus took included, and the bus takes a second offer without doing its work twice.
#[derive(Clone, Debug)]
pub struct SqlServerOutboxRelay {
    pool: SqlServerPool,
    policy: RetryPolicy,
    jitter: fn() -> f64,
}

/// The relay could not read or update the outbox. Every row of the batch is still pending.
#[derive(Debug, thiserror::Error)]
#[error("the outbox relay failed")]
pub struct RelayError(#[source] pub BoxError);

/// Whether a batch held the lane.
enum Lane {
    Held(usize),
    /// Another worker holds it; this batch rolled back without reading a row.
    Busy,
}

impl SqlServerOutboxRelay {
    /// A relay on C#'s retry curve, with a fresh jitter for every backoff. The pool must point
    /// at a database the migration runner has brought up to date.
    pub fn new(pool: SqlServerPool) -> Self {
        Self::with_retry(pool, RetryPolicy::CSHARP, kernel::retry::jitter)
    }

    /// A relay with its own retry curve and jitter source, so a test can pin both.
    pub fn with_retry(pool: SqlServerPool, policy: RetryPolicy, jitter: fn() -> f64) -> Self {
        Self {
            pool,
            policy,
            jitter,
        }
    }

    /// Offers the bus what is pending at `now`, and answers how many rows it offered, the one
    /// the bus refused included. Zero when there is nothing to offer or another worker holds
    /// the lane.
    pub async fn relay_pending<B: EventBus>(
        &self,
        now: Timestamp,
        bus: &B,
    ) -> Result<usize, RelayError> {
        let mut session = self.pool.acquire().await.map_err(failed)?;
        // On a failure the session drops with the transaction open, and SQL Server rolls it back
        // and releases the lane when the session ends.
        let lane = self.relay_batch(session.client(), now, bus).await?;
        session.release();
        match lane {
            Lane::Held(offered) => Ok(offered),
            Lane::Busy => Ok(0),
        }
    }

    async fn relay_batch<B: EventBus>(
        &self,
        client: &mut Client,
        now: Timestamp,
        bus: &B,
    ) -> Result<Lane, RelayError> {
        client.begin_transaction().await.map_err(failed)?;
        if !take_lane(client).await? {
            client.rollback_transaction().await.map_err(failed)?;
            return Ok(Lane::Busy);
        }
        let pending = select_pending(client, now).await?;
        let mut offered = 0;
        for row in &pending {
            offered += 1;
            let outcome = match &row.event {
                Ok(event) => bus
                    .publish(event)
                    .await
                    .map_err(|error| kernel::error_chain(&*error)),
                Err(unreadable) => Err(unreadable.clone()),
            };
            if let Err(error) = outcome {
                self.record_failure(client, row, &error, now).await?;
                // Nothing after a refused event moves before it does.
                break;
            }
            mark_sent(client, row.outbox_id, now).await?;
        }
        client.commit_transaction().await.map_err(failed)?;
        Ok(Lane::Held(offered))
    }

    /// Counts a refused offer as C# counts it: the attempt, the error and the instant the row is
    /// due again. The refusal that uses up the policy's attempts moves the row to quarantine in
    /// the same transaction.
    async fn record_failure(
        &self,
        client: &mut Client,
        pending: &Pending,
        error: &str,
        now: Timestamp,
    ) -> Result<(), RelayError> {
        // A negative count was refused when the row was read; counting starts again from zero.
        let attempt_count = pending.attempt_count.max(0).saturating_add(1);
        // At least one, so its magnitude is its value.
        let attempts = attempt_count.unsigned_abs();
        let next_attempt = self
            .policy
            .next_attempt(attempts, now, (self.jitter)())
            .map_err(|error| RelayError(Box::new(error)))?;
        client
            .execute(
                "UPDATE event_store.outbox \
                 SET attempt_count = @P1, last_error = @P2, next_attempt_at = @P3 \
                 WHERE outbox_id = @P4",
                &[
                    &attempt_count,
                    &error,
                    &offset(next_attempt),
                    &pending.outbox_id,
                ],
            )
            .await
            .map_err(failed)?;
        if !self.policy.gives_up_after(attempts) {
            tracing::warn!(
                outbox_id = pending.outbox_id,
                event_type = %pending.event_type,
                attempt_count,
                next_attempt_at = %next_attempt,
                error,
                "the bus refused an outbox event; it is offered again after the backoff",
            );
            return Ok(());
        }
        quarantine(client, pending.outbox_id, now).await?;
        tracing::error!(
            outbox_id = pending.outbox_id,
            event_type = %pending.event_type,
            attempt_count,
            error,
            "an outbox event moved to quarantine; every later event waits for an operator",
        );
        Ok(())
    }
}

/// Reads what the relay has left to deliver with C#'s `SqlServerDispatchHealthReader` statement,
/// for `workers --status` (ADR 0013). It claims no row and takes no lock, so it reads beside a
/// relay at work, or with none running.
pub async fn dispatch_health(client: &mut Client) -> Result<DispatchHealth, SqlError> {
    // The head is the oldest unsent row even while it waits out a backoff. A query for due rows
    // only would pass it by and name a later row, which cannot move before it does.
    let rows = client
        .simple_query(
            "SELECT p.global_position, p.enqueued_utc, p.attempt_count, p.next_attempt_at, \
                    (SELECT MAX(sent_utc) FROM event_store.outbox WHERE sent_utc IS NOT NULL), \
                    q.total \
             FROM (SELECT COUNT_BIG(*) AS total FROM event_store.outbox_quarantine) q \
             OUTER APPLY ( \
                 SELECT TOP (1) global_position, enqueued_utc, attempt_count, next_attempt_at \
                 FROM event_store.outbox WHERE sent_utc IS NULL ORDER BY outbox_id \
             ) p",
        )
        .await?
        .into_first_result()
        .await?;
    let row = only_row(rows)?;
    Ok(DispatchHealth {
        source: "SQL Server outbox",
        pending_position: nullable(&row, 0)?,
        pending_since: nullable_instant(&row, 1)?,
        last_success: nullable_instant(&row, 4)?,
        quarantined: Some(column(&row, 5)?),
        attempts: nullable(&row, 2)?,
        retry_at: nullable_instant(&row, 3)?,
        incomplete: false,
    })
}

// Transaction scope with no wait: a worker that finds the lane held does nothing this round and
// looks again at its next poll. 0 and 1 are grants and -1 is the lane held elsewhere; anything
// else is a call that went wrong, and a relay that read it as a busy lane would stall without a
// word.
async fn take_lane(client: &mut Client) -> Result<bool, RelayError> {
    let result = async {
        let rows = client
            .query(
                "DECLARE @result int; \
                 EXEC @result = sp_getapplock @Resource = @P1, @LockMode = 'Exclusive', \
                     @LockOwner = 'Transaction', @LockTimeout = 0; \
                 SELECT @result",
                &[&RELAY_LOCK_RESOURCE],
            )
            .await?
            .into_first_result()
            .await?;
        column::<i32>(&only_row(rows)?, 0)
    }
    .await
    .map_err(failed)?;
    match result {
        0 | 1 => Ok(true),
        -1 => Ok(false),
        result => Err(failed(SqlError::Lock {
            resource: RELAY_LOCK_RESOURCE,
            result,
        })),
    }
}

/// A row a batch took.
///
/// A row holding a value this host refuses, such as metadata that does not read, is still
/// taken. Its offer fails with the reason, so it backs off and reaches quarantine, where an
/// operator reads why.
struct Pending {
    outbox_id: i64,
    event_type: String,
    attempt_count: i32,
    event: Result<RelayedEvent, String>,
}

impl Pending {
    // The columns in select_pending's order.
    fn read(row: &Row) -> Result<Self, RelayError> {
        let outbox_id: i64 = column(row, 0).map_err(failed)?;
        let event_type = text(row, 1).map_err(failed)?;
        let payload = text(row, 2).map_err(failed)?;
        let metadata: &str = column(row, 3).map_err(failed)?;
        let occurred_utc = instant(row, 4).map_err(failed)?;
        let attempt_count: i32 = column(row, 5).map_err(failed)?;
        let global_position: i64 = column(row, 6).map_err(failed)?;
        let event_version: i16 = column(row, 7).map_err(failed)?;
        let event =
            relayed(attempt_count, metadata, event_version).map(|(metadata, event_version)| {
                RelayedEvent {
                    global_position,
                    event_type: event_type.clone(),
                    event_version,
                    payload,
                    metadata,
                    occurred_utc,
                }
            });
        Ok(Self {
            outbox_id,
            event_type,
            attempt_count,
            event,
        })
    }
}

/// The values a host checks before it trusts them. A C# host writes only values that pass, so a
/// refusal means a row written by hand or by a writer this host does not know.
fn relayed(
    attempt_count: i32,
    metadata: &str,
    event_version: i16,
) -> Result<(EventMetadata, u16), String> {
    // Only a refused offer writes the count, one more than it was, from a default of zero.
    if attempt_count < 0 {
        return Err(format!(
            "the outbox row's attempt_count is refused: {attempt_count} is negative"
        ));
    }
    let metadata = serde_json::from_str::<EventMetadata>(metadata)
        .map_err(|error| format!("the outbox row's metadata is refused: {error}"))?;
    let event_version = u16::try_from(event_version).map_err(|_| {
        format!("the outbox row's event_version is refused: {event_version} is negative")
    })?;
    Ok((metadata, event_version))
}

async fn select_pending(client: &mut Client, now: Timestamp) -> Result<Vec<Pending>, RelayError> {
    // UPDLOCK without READPAST: the lane's lock already keeps other relays out, and a row another
    // transaction holds must be waited for, never passed.
    let rows = async {
        client
            .query(
                "SELECT TOP (@P1) outbox_id, event_type, payload, metadata, occurred_utc, \
                        attempt_count, global_position, event_version \
                 FROM event_store.outbox o WITH (UPDLOCK, ROWLOCK) \
                 WHERE sent_utc IS NULL \
                   AND (next_attempt_at IS NULL OR next_attempt_at <= @P2) \
                   AND NOT EXISTS (SELECT 1 FROM event_store.outbox earlier \
                                   WHERE earlier.sent_utc IS NULL \
                                     AND earlier.outbox_id < o.outbox_id \
                                     AND earlier.next_attempt_at > @P2) \
                   AND NOT EXISTS (SELECT 1 FROM event_store.outbox_quarantine q \
                                   WHERE q.outbox_id < o.outbox_id) \
                 ORDER BY outbox_id",
                &[&BATCH_SIZE, &offset(now)],
            )
            .await?
            .into_first_result()
            .await
    }
    .await
    .map_err(failed)?;
    rows.iter().map(Pending::read).collect()
}

async fn mark_sent(client: &mut Client, outbox_id: i64, now: Timestamp) -> Result<(), RelayError> {
    client
        .execute(
            "UPDATE event_store.outbox SET sent_utc = @P1 WHERE outbox_id = @P2",
            &[&offset(now), &outbox_id],
        )
        .await
        .map_err(failed)?;
    Ok(())
}

// One statement moves the row, so the quarantine holds the error the refusal just recorded. T-SQL
// has no data-modifying CTE; DELETE ... OUTPUT ... INTO is its counterpart.
async fn quarantine(client: &mut Client, outbox_id: i64, now: Timestamp) -> Result<(), RelayError> {
    client
        .execute(
            "DELETE FROM event_store.outbox \
             OUTPUT DELETED.outbox_id, DELETED.event_id, DELETED.event_type, \
                    DELETED.event_version, DELETED.payload, DELETED.metadata, \
                    DELETED.occurred_utc, DELETED.attempt_count, DELETED.last_error, @P2 \
               INTO event_store.outbox_quarantine \
                    (outbox_id, event_id, event_type, event_version, payload, metadata, \
                     occurred_utc, attempt_count, final_error, quarantined_at) \
             WHERE outbox_id = @P1",
            &[&outbox_id, &offset(now)],
        )
        .await
        .map_err(failed)?;
    Ok(())
}

fn failed(error: impl Into<SqlError>) -> RelayError {
    RelayError(Box::new(error.into()))
}
