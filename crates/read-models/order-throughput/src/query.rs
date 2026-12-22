//! The meter as C#'s `IOrderThroughputStore` reads it: a tenant's buckets.

use kernel::{TenantId, Timestamp};
use projection_postgres::Timestamptz;
use sqlx::Row as _;
use sqlx::postgres::PgExecutor;

/// One second's count of order events, as the metrics page charts it: C#'s
/// `OrderThroughputRow`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OrderThroughputRow {
    pub second_utc: Timestamp,
    pub count: i64,
}

/// A tenant's buckets from PostgreSQL in the order of their seconds: C#'s `GetBucketsAsync`.
/// Empty for a tenant with no order event counted.
pub async fn buckets<'e>(
    executor: impl PgExecutor<'e>,
    tenant: TenantId,
) -> Result<Vec<OrderThroughputRow>, sqlx::Error> {
    let records = sqlx::query(
        "SELECT second_utc, count FROM read_models.order_throughput \
         WHERE tenant_id = $1 ORDER BY second_utc",
    )
    .bind(tenant.as_uuid())
    .fetch_all(executor)
    .await?;
    records
        .iter()
        .map(|record| {
            Ok(OrderThroughputRow {
                second_utc: record.try_get::<Timestamptz, _>("second_utc")?.0,
                count: record.try_get("count")?,
            })
        })
        .collect()
}
