//! The outbox relay over the C# reference's `outbox` tables (its migrations 0001, 0002 and 0022),
//! statement for statement its `OutboxProcessor` (ADR 0008), and the read of them its
//! `Workers --status` makes (migration 0032, ADR 0013). Pattern from Chapter 8.

use kernel::{
    BoxError, DispatchHealth, EventBus, EventMetadata, RelayedEvent, RetryPolicy, Timestamp,
};
use sqlx::postgres::{PgExecutor, PgPool, PgRow};
use sqlx::{PgConnection, Row as _};

use crate::Timestamptz;

/// The advisory lock a relay holds for its batch: C#'s number, so one lane relays at a time
/// across every worker, Rust or C#.
pub const RELAY_LOCK_KEY: i64 = 4_995_148_773_029_072_719;

/// The most rows one batch offers, as in C#.
const BATCH_SIZE: i32 = 100;

/// Relays the outbox to a host's in-process bus, oldest row first, in one lane across every
/// worker.
///
/// A read model keeps one checkpoint over the whole log, so no event may overtake another. A
/// batch is one transaction holding C#'s transaction-scoped advisory lock, and it stops at the
/// first event the bus refuses. That event is offered again after the policy's backoff and holds
/// back everything after it. After the policy's last attempt it moves to quarantine, where it
/// still holds them back until an operator acts: a quarantined event is a barrier, never
/// permission to lose it. A batch that ends early rolls back and leaves its rows pending, the
/// ones the bus took included, and the bus takes a second offer without doing its work twice.
#[derive(Clone, Debug)]
pub struct PostgresOutboxRelay {
    pool: PgPool,
    policy: RetryPolicy,
    jitter: fn() -> f64,
}

/// The relay could not read or update the outbox. Every row of the batch is still pending.
#[derive(Debug, thiserror::Error)]
#[error("the outbox relay failed")]
pub struct RelayError(#[source] pub BoxError);

impl PostgresOutboxRelay {
    /// A relay on C#'s retry curve, with a fresh jitter for every backoff. The pool must point
    /// at a database the migration runner has brought up to date.
    pub fn new(pool: PgPool) -> Self {
        Self::with_retry(pool, RetryPolicy::CSHARP, kernel::retry::jitter)
    }

    /// A relay with its own retry curve and jitter source, so a test can pin both.
    pub fn with_retry(pool: PgPool, policy: RetryPolicy, jitter: fn() -> f64) -> Self {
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
        let mut batch = self.pool.begin().await.map_err(failed)?;
        let lane: bool = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock($1)")
            .bind(RELAY_LOCK_KEY)
            .fetch_one(&mut *batch)
            .await
            .map_err(failed)?;
        if !lane {
            batch.rollback().await.map_err(failed)?;
            return Ok(0);
        }
        let pending = select_pending(&mut batch, now).await?;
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
                self.record_failure(&mut batch, row, &error, now).await?;
                // Nothing after a refused event moves before it does.
                break;
            }
            mark_sent(&mut batch, row.outbox_id, now).await?;
        }
        batch.commit().await.map_err(failed)?;
        Ok(offered)
    }

    /// Counts a refused offer as C# counts it: the attempt, the error and the instant the row is
    /// due again. The refusal that uses up the policy's attempts moves the row to quarantine in
    /// the same transaction.
    async fn record_failure(
        &self,
        batch: &mut PgConnection,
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
        sqlx::query(
            "UPDATE event_store.outbox \
             SET attempt_count = $1, last_error = $2, next_attempt_at = $3 \
             WHERE outbox_id = $4",
        )
        .bind(attempt_count)
        .bind(error)
        .bind(Timestamptz(next_attempt))
        .bind(pending.outbox_id)
        .execute(&mut *batch)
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
        quarantine(batch, pending.outbox_id, now).await?;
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

/// Reads what the relay has left to deliver with C#'s `PostgresDispatchHealthReader` statement,
/// for `workers --status` (ADR 0013), on a pool or one connection. It claims no row and takes no
/// lock, so it reads beside a relay at work, or with none running.
pub async fn dispatch_health<'e>(
    executor: impl PgExecutor<'e>,
) -> Result<DispatchHealth, sqlx::Error> {
    // The head is the oldest unsent row even while it waits out a backoff. A query for due rows
    // only would pass it by and name a later row, which cannot move before it does.
    let row = sqlx::query(
        "SELECT p.global_position, p.enqueued_utc, p.attempt_count, p.next_attempt_at, \
                (SELECT max(sent_utc) FROM event_store.outbox WHERE sent_utc IS NOT NULL), \
                q.total \
         FROM (SELECT count(*) AS total FROM event_store.outbox_quarantine) q \
         LEFT JOIN ( \
             SELECT global_position, enqueued_utc, attempt_count, next_attempt_at \
             FROM event_store.outbox WHERE sent_utc IS NULL ORDER BY outbox_id LIMIT 1 \
         ) p ON true",
    )
    .fetch_one(executor)
    .await?;
    let instant = |column: usize| -> Result<Option<Timestamp>, sqlx::Error> {
        Ok(row
            .try_get::<Option<Timestamptz>, _>(column)?
            .map(|Timestamptz(instant)| instant))
    };
    Ok(DispatchHealth {
        source: "PostgreSQL outbox",
        pending_position: row.try_get(0)?,
        pending_since: instant(1)?,
        last_success: instant(4)?,
        quarantined: Some(row.try_get(5)?),
        attempts: row.try_get(2)?,
        retry_at: instant(3)?,
        incomplete: false,
    })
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
    fn read(row: &PgRow) -> Result<Self, RelayError> {
        let outbox_id: i64 = row.try_get("outbox_id").map_err(failed)?;
        let attempt_count: i32 = row.try_get("attempt_count").map_err(failed)?;
        let event_type: String = row.try_get("event_type").map_err(failed)?;
        let event_version: i16 = row.try_get("event_version").map_err(failed)?;
        let metadata: String = row.try_get("metadata").map_err(failed)?;
        let global_position: i64 = row.try_get("global_position").map_err(failed)?;
        let payload: String = row.try_get("payload").map_err(failed)?;
        let Timestamptz(occurred_utc) = row.try_get("occurred_utc").map_err(failed)?;
        let event =
            relayed(attempt_count, &metadata, event_version).map(|(metadata, event_version)| {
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

async fn select_pending(
    batch: &mut PgConnection,
    now: Timestamp,
) -> Result<Vec<Pending>, RelayError> {
    // FOR UPDATE, not SKIP LOCKED: the lane's lock already keeps other relays out, and a row
    // another transaction holds must be waited for, never passed.
    let rows = sqlx::query(
        "SELECT outbox_id, event_type, payload::text AS payload, metadata::text AS metadata, \
                occurred_utc, attempt_count, global_position, event_version \
         FROM event_store.outbox o \
         WHERE sent_utc IS NULL \
           AND (next_attempt_at IS NULL OR next_attempt_at <= $1) \
           AND NOT EXISTS (SELECT 1 FROM event_store.outbox earlier \
                           WHERE earlier.sent_utc IS NULL AND earlier.outbox_id < o.outbox_id \
                             AND earlier.next_attempt_at > $1) \
           AND NOT EXISTS (SELECT 1 FROM event_store.outbox_quarantine q \
                           WHERE q.outbox_id < o.outbox_id) \
         ORDER BY outbox_id \
         LIMIT $2 \
         FOR UPDATE",
    )
    .bind(Timestamptz(now))
    .bind(BATCH_SIZE)
    .fetch_all(&mut *batch)
    .await
    .map_err(failed)?;
    rows.iter().map(Pending::read).collect()
}

async fn mark_sent(
    batch: &mut PgConnection,
    outbox_id: i64,
    now: Timestamp,
) -> Result<(), RelayError> {
    sqlx::query("UPDATE event_store.outbox SET sent_utc = $1 WHERE outbox_id = $2")
        .bind(Timestamptz(now))
        .bind(outbox_id)
        .execute(batch)
        .await
        .map_err(failed)?;
    Ok(())
}

// One statement moves the row, so the quarantine holds the error the refusal just recorded.
async fn quarantine(
    batch: &mut PgConnection,
    outbox_id: i64,
    now: Timestamp,
) -> Result<(), RelayError> {
    sqlx::query(
        "WITH moved AS ( \
             DELETE FROM event_store.outbox \
             WHERE outbox_id = $1 \
             RETURNING outbox_id, event_id, event_type, event_version, payload, metadata, \
                       occurred_utc, attempt_count, last_error) \
         INSERT INTO event_store.outbox_quarantine \
             (outbox_id, event_id, event_type, event_version, payload, metadata, occurred_utc, \
              attempt_count, final_error, quarantined_at) \
         SELECT outbox_id, event_id, event_type, event_version, payload, metadata, occurred_utc, \
                attempt_count, last_error, $2 \
         FROM moved",
    )
    .bind(outbox_id)
    .bind(Timestamptz(now))
    .execute(batch)
    .await
    .map_err(failed)?;
    Ok(())
}

fn failed(error: sqlx::Error) -> RelayError {
    RelayError(Box::new(error))
}
