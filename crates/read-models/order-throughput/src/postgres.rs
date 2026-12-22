//! The meter's SQL over the shared schema: the C# statements' semantics, row for row.

use kernel::TenantId;
use projection::{Notification, Row, Rows};
use projection_postgres::{SqlTables, Timestamptz};
use sqlx::Row as _;
use sqlx::postgres::PgConnection;

use crate::ORDER_THROUGHPUT;
use crate::projection::OrderThroughputChange;
use crate::row::BucketRow;

/// The meter's table in PostgreSQL, for a `PostgresProjectionStore`.
#[derive(Debug)]
pub struct OrderThroughputSql;

impl SqlTables for OrderThroughputSql {
    type Change = OrderThroughputChange;

    const TABLES: &'static [&'static str] = &[ORDER_THROUGHPUT];

    // C#'s upsert, then its prune, measured from the event's own second. C# computes where the
    // window starts between the two and throws in the first five minutes of year 1. Computing it
    // first fails the same delivery before either statement runs, and the transaction keeps
    // nothing either way. Both instants bind as Npgsql writes them.
    async fn write(
        connection: &mut PgConnection,
        tenant: TenantId,
        change: &OrderThroughputChange,
    ) -> Result<Option<Notification>, sqlx::Error> {
        let first_kept = change
            .first_kept_second()
            .map_err(|error| sqlx::Error::Encode(Box::new(error)))?;
        sqlx::query(
            "INSERT INTO read_models.order_throughput (tenant_id, second_utc, count) \
             VALUES ($1, $2, 1) \
             ON CONFLICT (tenant_id, second_utc) DO UPDATE \
             SET count = order_throughput.count + 1",
        )
        .bind(tenant.as_uuid())
        .bind(Timestamptz(change.second))
        .execute(&mut *connection)
        .await?;
        sqlx::query(
            "DELETE FROM read_models.order_throughput \
             WHERE tenant_id = $1 AND second_utc < $2",
        )
        .bind(tenant.as_uuid())
        .bind(Timestamptz(first_kept))
        .execute(connection)
        .await?;
        Ok(Some(change.notification()))
    }

    async fn rows(connection: &mut PgConnection) -> Result<Rows, sqlx::Error> {
        let records = sqlx::query(
            "SELECT tenant_id, second_utc, count FROM read_models.order_throughput \
             ORDER BY tenant_id, second_utc",
        )
        .fetch_all(connection)
        .await?;
        let rows = records
            .iter()
            .map(|record| {
                Ok(Row::from(BucketRow {
                    tenant_id: record.try_get("tenant_id")?,
                    second_utc: record.try_get::<Timestamptz, _>("second_utc")?.0,
                    count: record.try_get("count")?,
                }))
            })
            .collect::<Result<Vec<_>, sqlx::Error>>()?;
        Ok(Rows::from([(ORDER_THROUGHPUT.to_owned(), rows)]))
    }
}
