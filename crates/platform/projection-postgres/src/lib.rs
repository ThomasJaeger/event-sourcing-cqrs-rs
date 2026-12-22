//! The PostgreSQL [`ProjectionStore`]: a read model's tables and its checkpoint in the shared
//! schema, written in one transaction (ADR 0007). Pattern from Chapter 13.
//!
//! The checkpoint statements are the C# ones, row for row: the lock inserts the checkpoint at
//! zero if it is missing and then takes it `FOR UPDATE`, and the advance only ever moves it
//! forward. A C# handler and this store applying the same projection therefore queue on one row,
//! and whichever comes second finds the event at or below the checkpoint.
//!
//! A write's notification goes out with the C# publisher's statement, `pg_notify` on
//! `projection_committed` inside the delivery's transaction, so a C# web host sharing the
//! database refreshes its pages on a change this edition made.
//!
//! A read model binds and reads its `TIMESTAMPTZ` columns through [`Timestamptz`], the event
//! store's encoding of the shared schema's instants, so its rows match what Npgsql writes.
//!
//! [`PostgresWorkflowLock`] lives here for the reason C#'s lives in its read-model adapter: the
//! read-model database is the one every C# host shares, whatever its event store (ADR 0008).
//!
//! [`PostgresDispatchCheckpoint`] keeps how far a feed without an outbox has delivered the log, in
//! the same table and for the same reason (ADR 0015).
//!
//! [`consumer_progress`] reads every checkpoint for `workers --status` (ADR 0013).

mod dispatch;
mod lock;
mod progress;

use std::fmt;
use std::future::Future;
use std::marker::PhantomData;

use kernel::TenantId;
use projection::{
    Applied, CHANNEL, Delivery, Notification, Projection, ProjectionStore, Rows, StoreError,
};
use sqlx::postgres::{PgConnection, PgExecutor, PgPool};

pub use dispatch::PostgresDispatchCheckpoint;
pub use event_store_postgres::Timestamptz;
pub use lock::{HeldLock, PostgresWorkflowLock};
pub use progress::{ConsumerProgress, consumer_progress};

/// A read model's SQL: how one change is written, and how its rows read back.
pub trait SqlTables: Send + Sync + 'static {
    type Change: Send + Sync;

    /// The read model's tables, schema-qualified. [`PostgresProjectionStore::clear`] empties them.
    const TABLES: &'static [&'static str];

    /// Writes one change for one tenant, inside the delivery's transaction, and returns the
    /// notification the change makes, if any. The store publishes it in the same transaction.
    fn write<'c>(
        connection: &'c mut PgConnection,
        tenant: TenantId,
        change: &'c Self::Change,
    ) -> impl Future<Output = Result<Option<Notification>, sqlx::Error>> + Send + 'c;

    /// Every row, each table in key order, in the text a reader of the table sees
    /// (`projection::columns`). Select a `NUMERIC` column as PostgreSQL's text (`total::text`):
    /// sqlx decodes a zero without its scale, so `0.0000` would read back as `0`.
    fn rows<'c>(
        connection: &'c mut PgConnection,
    ) -> impl Future<Output = Result<Rows, sqlx::Error>> + Send + 'c;
}

/// A [`ProjectionStore`] over a read model's tables in PostgreSQL.
pub struct PostgresProjectionStore<P, T> {
    pool: PgPool,
    read_model: PhantomData<fn() -> (P, T)>,
}

fn failed(error: sqlx::Error) -> StoreError {
    StoreError::from(Box::new(error) as kernel::BoxError)
}

impl<P: Projection, T: SqlTables<Change = P::Change>> PostgresProjectionStore<P, T> {
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            read_model: PhantomData,
        }
    }

    /// Empties the read model and forgets its checkpoint, in one transaction, so the next
    /// catch-up rebuilds it from the first event. Run it only while nothing delivers to this
    /// projection: a delivery between the two would be lost to the rebuild.
    pub async fn clear(&self) -> Result<(), StoreError> {
        let mut transaction = self.pool.begin().await.map_err(failed)?;
        for table in T::TABLES {
            // The names are the read model's own constants, never input.
            sqlx::query(sqlx::AssertSqlSafe(format!("DELETE FROM {table}")))
                .execute(&mut *transaction)
                .await
                .map_err(failed)?;
        }
        sqlx::query("DELETE FROM read_models.projection_checkpoints WHERE projection_name = $1")
            .bind(P::NAME)
            .execute(&mut *transaction)
            .await
            .map_err(failed)?;
        transaction.commit().await.map_err(failed)
    }
}

impl<P, T> Clone for PostgresProjectionStore<P, T> {
    fn clone(&self) -> Self {
        Self {
            pool: self.pool.clone(),
            read_model: PhantomData,
        }
    }
}

impl<P: Projection, T> fmt::Debug for PostgresProjectionStore<P, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PostgresProjectionStore")
            .field("projection", &P::NAME)
            .finish_non_exhaustive()
    }
}

// The C# lock, split in two because a prepared statement holds one command: create the row at
// zero if this is the projection's first delivery, then take it for the rest of the transaction.
async fn lock_checkpoint(connection: &mut PgConnection, name: &str) -> Result<i64, sqlx::Error> {
    sqlx::query(
        "INSERT INTO read_models.projection_checkpoints (projection_name, position) \
         VALUES ($1, 0) ON CONFLICT DO NOTHING",
    )
    .bind(name)
    .execute(&mut *connection)
    .await?;
    sqlx::query_scalar(
        "SELECT position FROM read_models.projection_checkpoints \
         WHERE projection_name = $1 FOR UPDATE",
    )
    .bind(name)
    .fetch_one(&mut *connection)
    .await
}

async fn checkpoint_position(
    executor: impl PgExecutor<'_>,
    name: &str,
) -> Result<Option<i64>, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT position FROM read_models.projection_checkpoints WHERE projection_name = $1",
    )
    .bind(name)
    .fetch_optional(executor)
    .await
}

/// What moved a checkpoint.
#[derive(Clone, Copy, Debug)]
enum Advance {
    /// An event was delivered. The row is stamped with the database clock, so an operator sees
    /// when the consumer last applied something (migration 0032).
    Delivered,
    /// The log held nothing for the consumer up to there, so the stamp stays as it was.
    Passed,
}

// The C# advance: forward only.
async fn advance_checkpoint(
    executor: impl PgExecutor<'_>,
    name: &str,
    position: i64,
    advance: Advance,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO read_models.projection_checkpoints AS pc \
             (projection_name, position, last_success_utc) \
         VALUES ($1, $2, CASE WHEN $3 AND $2 > 0 THEN clock_timestamp() END) \
         ON CONFLICT (projection_name) DO UPDATE \
             SET position = EXCLUDED.position, \
                 last_success_utc = COALESCE(EXCLUDED.last_success_utc, pc.last_success_utc) \
         WHERE EXCLUDED.position > pc.position",
    )
    .bind(name)
    .bind(position)
    .bind(matches!(advance, Advance::Delivered))
    .execute(executor)
    .await
    .map(|_| ())
}

// The C# publisher's statement. PostgreSQL holds the notification until the transaction
// commits and drops it on rollback, so a reader is never told of a change it cannot read. It
// refuses a payload of 8000 bytes or more, which fails the delivery; an envelope of names and
// ids stays far below that.
async fn publish(connection: &mut PgConnection, payload: &str) -> Result<(), sqlx::Error> {
    sqlx::query("SELECT pg_notify($1, $2)")
        .bind(CHANNEL)
        .bind(payload)
        .execute(connection)
        .await
        .map(|_| ())
}

impl<P: Projection, T: SqlTables<Change = P::Change>> ProjectionStore<P>
    for PostgresProjectionStore<P, T>
{
    async fn apply(&self, delivery: &Delivery, change: &P::Change) -> Result<Applied, StoreError> {
        let mut transaction = self.pool.begin().await.map_err(failed)?;
        let checkpoint = lock_checkpoint(&mut transaction, P::NAME)
            .await
            .map_err(failed)?;
        if delivery.global_position <= checkpoint {
            // Rolling back also removes a checkpoint row the lock just created.
            transaction.rollback().await.map_err(failed)?;
            return Ok(Applied::AtOrBelowCheckpoint);
        }
        let notification = T::write(&mut transaction, delivery.tenant, change)
            .await
            .map_err(failed)?;
        if let Some(notification) = &notification {
            let payload = notification
                .envelope(P::NAME, delivery.tenant)
                .map_err(|error| StoreError::from(Box::new(error) as kernel::BoxError))?;
            publish(&mut transaction, &payload).await.map_err(failed)?;
        }
        advance_checkpoint(
            &mut *transaction,
            P::NAME,
            delivery.global_position,
            Advance::Delivered,
        )
        .await
        .map_err(failed)?;
        transaction.commit().await.map_err(failed)?;
        Ok(Applied::Written { notification })
    }

    async fn checkpoint(&self) -> Result<Option<i64>, StoreError> {
        checkpoint_position(&self.pool, P::NAME)
            .await
            .map_err(failed)
    }

    async fn rows(&self) -> Result<Rows, StoreError> {
        let mut connection = self.pool.acquire().await.map_err(failed)?;
        T::rows(&mut connection).await.map_err(failed)
    }
}
