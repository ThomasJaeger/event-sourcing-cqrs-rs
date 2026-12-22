//! The checkpoint of a feed that keeps no outbox, in the table C#'s `PostgresCheckpointStore`
//! keeps it in, beside the projections' own (ADR 0015).

use kernel::{BoxError, DispatchCheckpoint};
use sqlx::postgres::PgPool;

use crate::{Advance, advance_checkpoint, checkpoint_position};

/// One feed's row in `read_models.projection_checkpoints`.
///
/// Its statements are C#'s, so whichever edition's worker runs next goes on from where the last
/// one stopped, and `--status` reads the row with the projections' own.
#[derive(Clone, Debug)]
pub struct PostgresDispatchCheckpoint {
    pool: PgPool,
    name: &'static str,
}

impl PostgresDispatchCheckpoint {
    /// The checkpoint a feed keeps under `name`, which no projection may have.
    pub fn new(pool: PgPool, name: &'static str) -> Self {
        Self { pool, name }
    }
}

impl DispatchCheckpoint for PostgresDispatchCheckpoint {
    async fn position(&self) -> Result<i64, BoxError> {
        Ok(checkpoint_position(&self.pool, self.name)
            .await?
            .unwrap_or_default())
    }

    async fn delivered(&self, position: i64) -> Result<(), BoxError> {
        Ok(advance_checkpoint(&self.pool, self.name, position, Advance::Delivered).await?)
    }

    async fn passed(&self, position: i64) -> Result<(), BoxError> {
        Ok(advance_checkpoint(&self.pool, self.name, position, Advance::Passed).await?)
    }
}
