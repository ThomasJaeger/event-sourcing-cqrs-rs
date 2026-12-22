//! Every projection's progress, read with the statement C#'s checkpoint store reads it with for
//! `Workers --status` (ADR 0013).

use kernel::Timestamp;
use sqlx::postgres::PgExecutor;

use crate::Timestamptz;

/// One checkpoint: how far a projection has read the log, and when it last applied an event.
/// C#'s `ConsumerProgress`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConsumerProgress {
    pub name: String,
    pub position: i64,
    /// `None` until the projection applies an event after migration 0032 added the column. A
    /// rebuild that applies nothing leaves it as it was.
    pub last_success: Option<Timestamp>,
}

/// Every checkpoint, its rows sorted by name in the database's collation, as C#'s statement
/// sorts them, read on a pool or one connection. It takes no lock, so it reads beside
/// projections at work.
pub async fn consumer_progress<'e>(
    executor: impl PgExecutor<'e>,
) -> Result<Vec<ConsumerProgress>, sqlx::Error> {
    let rows: Vec<(String, i64, Option<Timestamptz>)> = sqlx::query_as(
        "SELECT projection_name, position, last_success_utc \
         FROM read_models.projection_checkpoints ORDER BY projection_name",
    )
    .fetch_all(executor)
    .await?;
    Ok(rows
        .into_iter()
        .map(|(name, position, last_success)| ConsumerProgress {
            name,
            position,
            last_success: last_success.map(|Timestamptz(instant)| instant),
        })
        .collect())
}
