//! The idempotency store over the C# reference's `command_intents` and `command_idempotency`
//! tables (its SQL Server migrations 0003, 0007 and 0008), statement for statement its
//! `SqlServerIdempotencyStore`.
//!
//! A key is matched by its UTF-8 bytes. The readable key column has a case-insensitive collation
//! and SQL's trailing-space rules, so `Key` and `key ` would be one key there; the bytes keep
//! every key the event metadata can hold apart.

use kernel::{CommandClaim, CommandKey, IdempotencyStore, IdempotencyStoreError, TenantId};

use crate::SqlServerPool;
use crate::sql::{SqlError, column, nullable, only_row};

/// Binds each key to the first request that claims it, and records each key whose command
/// completed. A C# host and a Rust host sharing a database share these bindings, so a retry is
/// recognized whichever host first ran the command.
#[derive(Clone, Debug)]
pub struct SqlServerIdempotencyStore {
    pool: SqlServerPool,
}

impl SqlServerIdempotencyStore {
    /// The pool must point at a database the migration runner has brought up to date.
    pub fn new(pool: SqlServerPool) -> Self {
        Self { pool }
    }
}

impl IdempotencyStore for SqlServerIdempotencyStore {
    async fn claim(
        &self,
        tenant: TenantId,
        key: &CommandKey,
        fingerprint: &str,
    ) -> Result<CommandClaim, IdempotencyStoreError> {
        let mut session = self.pool.acquire().await.map_err(failed)?;
        // One batch, as C# sends it. The insert's range lock waits out a racing claim of the same
        // key and then sees the winner's row; it is held only for the insert, so the key range is
        // free again before the command takes the workflow and aggregate locks. A key completed
        // before claims kept fingerprints is bound to none, because nothing can verify a retry
        // against it.
        let rows = async {
            session
                .client()
                .query(
                    "INSERT INTO event_store.command_intents \
                         (tenant_id, idempotency_key_bytes, request_fingerprint) \
                     SELECT @P1, @P2, CASE WHEN EXISTS ( \
                         SELECT 1 FROM event_store.command_idempotency \
                         WHERE tenant_id = @P1 AND idempotency_key_bytes = @P2) \
                         THEN NULL ELSE @P3 END \
                     WHERE NOT EXISTS ( \
                         SELECT 1 FROM event_store.command_intents WITH (UPDLOCK, HOLDLOCK) \
                         WHERE tenant_id = @P1 AND idempotency_key_bytes = @P2); \
                     SELECT i.request_fingerprint, CAST(IIF(c.tenant_id IS NULL, 0, 1) AS bit) \
                     FROM event_store.command_intents i \
                     LEFT JOIN event_store.command_idempotency c \
                       ON c.tenant_id = i.tenant_id \
                      AND c.idempotency_key_bytes = i.idempotency_key_bytes \
                     WHERE i.tenant_id = @P1 AND i.idempotency_key_bytes = @P2",
                    &[&tenant.as_uuid(), &key.as_str().as_bytes(), &fingerprint],
                )
                .await?
                .into_first_result()
                .await
        }
        .await
        .map_err(failed)?;
        session.release();
        // Nothing deletes a claim, so a missing row is a defect, not a race.
        let Ok(row) = only_row(rows) else {
            return Err(IdempotencyStoreError(
                "The command binding disappeared during dispatch.".into(),
            ));
        };
        Ok(CommandClaim {
            fingerprint: nullable::<&str>(&row, 0)
                .map_err(failed)?
                .map(str::to_owned),
            completed: column::<bool>(&row, 1).map_err(failed)?,
        })
    }

    // T-SQL has no ON CONFLICT. INSERT ... SELECT ... WHERE NOT EXISTS under UPDLOCK and HOLDLOCK
    // is the form that decides a race in the engine: the range lock holds the key even while no
    // row exists, so a second writer waits, then sees the row and inserts nothing. The loser
    // learns it lost from a count of zero, never from a constraint violation.
    async fn record_completion(
        &self,
        tenant: TenantId,
        key: &CommandKey,
        command_type: &str,
    ) -> Result<bool, IdempotencyStoreError> {
        let mut session = self.pool.acquire().await.map_err(failed)?;
        let done = session
            .client()
            .execute(
                "INSERT INTO event_store.command_idempotency \
                     (tenant_id, idempotency_key, command_type) \
                 SELECT @P1, @P2, @P3 \
                 WHERE NOT EXISTS ( \
                     SELECT 1 FROM event_store.command_idempotency WITH (UPDLOCK, HOLDLOCK) \
                     WHERE tenant_id = @P1 AND idempotency_key_bytes = @P4)",
                &[
                    &tenant.as_uuid(),
                    &key.as_str(),
                    &command_type,
                    &key.as_str().as_bytes(),
                ],
            )
            .await
            .map_err(failed)?;
        session.release();
        Ok(done.total() == 1)
    }
}

fn failed(error: impl Into<SqlError>) -> IdempotencyStoreError {
    IdempotencyStoreError(Box::new(error.into()))
}
