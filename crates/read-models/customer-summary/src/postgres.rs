//! The summary's SQL over the shared schema: the C# statements' semantics, row for row.

use kernel::{TenantId, Timestamp};
use projection::{Notification, Row, Rows};
use projection_postgres::{SqlTables, Timestamptz};
use shared_kernel::Decimal;
use sqlx::Row as _;
use sqlx::postgres::PgConnection;
use uuid::Uuid;

use crate::projection::{CustomerSummaryChange, Placement};
use crate::row::{OrderRecordRow, SummaryRow};
use crate::{CUSTOMER_SUMMARY, CUSTOMER_SUMMARY_ORDERS};

/// The summary's tables in PostgreSQL, for a `PostgresProjectionStore`.
#[derive(Debug)]
pub struct CustomerSummarySql;

impl SqlTables for CustomerSummarySql {
    type Change = CustomerSummaryChange;

    const TABLES: &'static [&'static str] = &[CUSTOMER_SUMMARY, CUSTOMER_SUMMARY_ORDERS];

    async fn write(
        connection: &mut PgConnection,
        tenant: TenantId,
        change: &CustomerSummaryChange,
    ) -> Result<Option<Notification>, sqlx::Error> {
        match change {
            CustomerSummaryChange::Place {
                placement,
                last_updated_utc,
            } => place(connection, tenant, placement, *last_updated_utc).await?,
            CustomerSummaryChange::Cancel {
                order_id,
                last_updated_utc,
            } => cancel(connection, tenant, *order_id, *last_updated_utc).await?,
        }
        Ok(None)
    }

    async fn rows(connection: &mut PgConnection) -> Result<Rows, sqlx::Error> {
        let summaries = summary_rows(&mut *connection).await?;
        let orders = order_rows(connection).await?;
        Ok(Rows::from([
            (CUSTOMER_SUMMARY.to_owned(), summaries),
            (CUSTOMER_SUMMARY_ORDERS.to_owned(), orders),
        ]))
    }
}

// The summary's upsert, then the order's record, as C# orders them. PostgreSQL rounds the amount
// to each column's four places and refuses one too large for either, so an amount the record
// cannot hold fails the delivery after the summary took it, and the transaction keeps neither.
// The currency is written only when the summary opens, and GREATEST never moves the last order
// back. A record already there keeps its first total.
async fn place(
    connection: &mut PgConnection,
    tenant: TenantId,
    placement: &Placement,
    last_updated_utc: Timestamp,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO read_models.customer_summary AS cs \
             (customer_id, order_count, lifetime_value_amount, lifetime_value_currency, \
              last_order_utc, last_updated_utc, tenant_id) \
         VALUES ($1, 1, $2, $3, $4, $5, $6) \
         ON CONFLICT (tenant_id, customer_id) DO UPDATE \
         SET order_count = cs.order_count + 1, \
             lifetime_value_amount = cs.lifetime_value_amount + EXCLUDED.lifetime_value_amount, \
             last_order_utc = GREATEST(cs.last_order_utc, EXCLUDED.last_order_utc), \
             last_updated_utc = EXCLUDED.last_updated_utc",
    )
    .bind(placement.customer_id)
    .bind(placement.total.amount())
    .bind(placement.total.currency().to_string())
    .bind(Timestamptz(placement.placed_utc))
    .bind(Timestamptz(last_updated_utc))
    .bind(tenant.as_uuid())
    .execute(&mut *connection)
    .await?;
    sqlx::query(
        "INSERT INTO read_models.customer_summary_orders \
             (customer_id, order_id, total_amount, total_currency, placed_utc, tenant_id) \
         VALUES ($1, $2, $3, $4, $5, $6) \
         ON CONFLICT (tenant_id, customer_id, order_id) DO NOTHING",
    )
    .bind(placement.customer_id)
    .bind(placement.order_id)
    .bind(placement.total.amount())
    .bind(placement.total.currency().to_string())
    .bind(Timestamptz(placement.placed_utc))
    .bind(tenant.as_uuid())
    .execute(connection)
    .await?;
    Ok(())
}

// C# reads the order's record, nets it out of the summary and deletes it: three statements in one
// transaction, kept as three here. Nothing can write between them: only this projection writes
// these tables, and every delivery to it holds its checkpoint row's lock. A tenant holds two
// records of one order only when its log placed the order for two customers. C# then reads
// whichever PostgreSQL returns first; this edition reads the lowest customer id's, as the
// in-memory tables do.
async fn cancel(
    connection: &mut PgConnection,
    tenant: TenantId,
    order_id: Uuid,
    last_updated_utc: Timestamp,
) -> Result<(), sqlx::Error> {
    let record = sqlx::query(
        "SELECT customer_id, total_amount FROM read_models.customer_summary_orders \
         WHERE order_id = $1 AND tenant_id = $2 \
         ORDER BY customer_id LIMIT 1",
    )
    .bind(order_id)
    .bind(tenant.as_uuid())
    .fetch_optional(&mut *connection)
    .await?;
    let Some(record) = record else {
        return Ok(());
    };
    let customer_id: Uuid = record.try_get("customer_id")?;
    let total_amount: Decimal = record.try_get("total_amount")?;
    sqlx::query(
        "UPDATE read_models.customer_summary \
         SET order_count = order_count - 1, \
             lifetime_value_amount = lifetime_value_amount - $1, \
             last_updated_utc = $2 \
         WHERE customer_id = $3 AND tenant_id = $4",
    )
    .bind(total_amount)
    .bind(Timestamptz(last_updated_utc))
    .bind(customer_id)
    .bind(tenant.as_uuid())
    .execute(&mut *connection)
    .await?;
    sqlx::query(
        "DELETE FROM read_models.customer_summary_orders \
         WHERE customer_id = $1 AND order_id = $2 AND tenant_id = $3",
    )
    .bind(customer_id)
    .bind(order_id)
    .bind(tenant.as_uuid())
    .execute(connection)
    .await?;
    Ok(())
}

// Amounts are read as text so they keep the scale they were stored with.
async fn summary_rows(connection: &mut PgConnection) -> Result<Vec<Row>, sqlx::Error> {
    let records = sqlx::query(
        "SELECT tenant_id, customer_id, order_count, \
                lifetime_value_amount::text AS lifetime_value_amount, lifetime_value_currency, \
                last_order_utc, last_updated_utc \
         FROM read_models.customer_summary ORDER BY tenant_id, customer_id",
    )
    .fetch_all(connection)
    .await?;
    records
        .iter()
        .map(|record| {
            Ok(Row::from(SummaryRow {
                tenant_id: record.try_get("tenant_id")?,
                customer_id: record.try_get("customer_id")?,
                order_count: record.try_get("order_count")?,
                lifetime_value_amount: record.try_get("lifetime_value_amount")?,
                lifetime_value_currency: record.try_get("lifetime_value_currency")?,
                last_order_utc: record.try_get::<Timestamptz, _>("last_order_utc")?.0,
                last_updated_utc: record.try_get::<Timestamptz, _>("last_updated_utc")?.0,
            }))
        })
        .collect()
}

async fn order_rows(connection: &mut PgConnection) -> Result<Vec<Row>, sqlx::Error> {
    let records = sqlx::query(
        "SELECT tenant_id, customer_id, order_id, total_amount::text AS total_amount, \
                total_currency, placed_utc \
         FROM read_models.customer_summary_orders \
         ORDER BY tenant_id, customer_id, order_id",
    )
    .fetch_all(connection)
    .await?;
    records
        .iter()
        .map(|record| {
            Ok(Row::from(OrderRecordRow {
                tenant_id: record.try_get("tenant_id")?,
                customer_id: record.try_get("customer_id")?,
                order_id: record.try_get("order_id")?,
                total_amount: record.try_get("total_amount")?,
                total_currency: record.try_get("total_currency")?,
                placed_utc: record.try_get::<Timestamptz, _>("placed_utc")?.0,
            }))
        })
        .collect()
}
