//! The workflow lock in PostgreSQL, statement for statement C#'s `PostgresWorkflowLock`.

use std::fmt;

use kernel::{LockError, WorkflowLock};
use sqlx::Transaction;
use sqlx::postgres::{PgPool, Postgres};

/// The workflow lock as a transaction-scoped advisory lock, `pg_advisory_xact_lock`, held by a
/// transaction opened for it.
///
/// C# takes it in the read-model database, which every one of its event store providers shares,
/// so point this lock's pool there too: a C# host and a Rust host then exclude each other on the
/// same keys. A held key keeps one connection busy until it is let go. Give the lock a pool of
/// its own, sized for the workflows that may run at once, so holders never starve the writes they
/// are waiting to make.
#[derive(Clone, Debug)]
pub struct PostgresWorkflowLock {
    pool: PgPool,
}

impl PostgresWorkflowLock {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }
}

/// A key a [`PostgresWorkflowLock`] holds: the open transaction that took it. Ending the
/// transaction lets the next holder in, whether it is released, dropped, or its connection is
/// lost.
pub struct HeldLock(Transaction<'static, Postgres>);

impl fmt::Debug for HeldLock {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("HeldLock")
    }
}

impl WorkflowLock for PostgresWorkflowLock {
    type Held = HeldLock;

    async fn hold(&self, key: i64) -> Result<HeldLock, LockError> {
        let mut transaction = self.pool.begin().await.map_err(failed)?;
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(key)
            .execute(&mut *transaction)
            .await
            .map_err(failed)?;
        Ok(HeldLock(transaction))
    }

    // The transaction wrote nothing; rolling it back only ends it.
    async fn release(&self, held: HeldLock) -> Result<(), LockError> {
        held.0.rollback().await.map_err(failed)
    }
}

fn failed(error: sqlx::Error) -> LockError {
    LockError(Box::new(error))
}
