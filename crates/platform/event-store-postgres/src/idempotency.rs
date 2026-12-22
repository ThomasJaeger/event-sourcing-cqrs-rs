//! The idempotency store over the C# reference's `command_intents` and `command_idempotency`
//! tables (its migrations 0007, 0019 and 0031), statement for statement its
//! `PostgresIdempotencyStore`.

use kernel::{CommandClaim, CommandKey, IdempotencyStore, IdempotencyStoreError, TenantId};
use sqlx::postgres::PgPool;

/// Binds each key to the first request that claims it, and records each key whose command
/// completed. A C# host and a Rust host sharing a database share these bindings, so a retry is
/// recognized whichever host first ran the command.
#[derive(Clone, Debug)]
pub struct PostgresIdempotencyStore {
    pool: PgPool,
}

impl PostgresIdempotencyStore {
    /// The pool must point at a database the migration runner has brought up to date.
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }
}

impl IdempotencyStore for PostgresIdempotencyStore {
    async fn claim(
        &self,
        tenant: TenantId,
        key: &CommandKey,
        fingerprint: &str,
    ) -> Result<CommandClaim, IdempotencyStoreError> {
        let mut connection = self.pool.acquire().await.map_err(failed)?;
        // Two statements, as C# sends them. The insert waits out a racing claim of the same key,
        // and the select then reads with a fresh READ COMMITTED snapshot that holds the winner's
        // row. One statement with a CTE reads with the snapshot taken before that wait and can
        // miss it. A key completed before claims kept fingerprints is bound to none, because
        // nothing can verify a retry against it.
        sqlx::query(
            "INSERT INTO event_store.command_intents \
                 (tenant_id, idempotency_key, request_fingerprint) \
             SELECT $1, $2, CASE WHEN EXISTS ( \
                 SELECT 1 FROM event_store.command_idempotency \
                 WHERE tenant_id = $1 AND idempotency_key = $2) \
                 THEN NULL ELSE $3 END \
             ON CONFLICT (tenant_id, idempotency_key) DO NOTHING",
        )
        .bind(tenant.as_uuid())
        .bind(key.as_str())
        .bind(fingerprint)
        .execute(&mut *connection)
        .await
        .map_err(failed)?;
        let binding: Option<(Option<String>, bool)> = sqlx::query_as(
            "SELECT i.request_fingerprint, c.tenant_id IS NOT NULL \
             FROM event_store.command_intents i \
             LEFT JOIN event_store.command_idempotency c \
               ON c.tenant_id = i.tenant_id AND c.idempotency_key = i.idempotency_key \
             WHERE i.tenant_id = $1 AND i.idempotency_key = $2",
        )
        .bind(tenant.as_uuid())
        .bind(key.as_str())
        .fetch_optional(&mut *connection)
        .await
        .map_err(failed)?;
        // Nothing deletes a claim, so a missing row is a defect, not a race.
        let Some((fingerprint, completed)) = binding else {
            return Err(IdempotencyStoreError(
                "The command binding disappeared during dispatch.".into(),
            ));
        };
        Ok(CommandClaim {
            fingerprint,
            completed,
        })
    }

    async fn record_completion(
        &self,
        tenant: TenantId,
        key: &CommandKey,
        command_type: &str,
    ) -> Result<bool, IdempotencyStoreError> {
        let done = sqlx::query(
            "INSERT INTO event_store.command_idempotency \
                 (tenant_id, idempotency_key, command_type) \
             VALUES ($1, $2, $3) \
             ON CONFLICT (tenant_id, idempotency_key) DO NOTHING",
        )
        .bind(tenant.as_uuid())
        .bind(key.as_str())
        .bind(command_type)
        .execute(&self.pool)
        .await
        .map_err(failed)?;
        Ok(done.rows_affected() == 1)
    }
}

fn failed(error: sqlx::Error) -> IdempotencyStoreError {
    IdempotencyStoreError(Box::new(error))
}
