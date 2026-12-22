//! The payment lookup's SQL over the shared schema, and the query the return workflow asks it.

use kernel::TenantId;
use projection::{Notification, Row, Rows};
use projection_postgres::SqlTables;
use sqlx::Row as _;
use sqlx::postgres::{PgConnection, PgExecutor};
use uuid::Uuid;

use crate::ORDER_ID_TO_PAYMENT_ID;
use crate::projection::PaymentMapping;
use crate::row::PaymentRow;

/// The payment lookup's table in PostgreSQL, for a `PostgresProjectionStore`.
#[derive(Debug)]
pub struct OrderIdToPaymentIdSql;

impl SqlTables for OrderIdToPaymentIdSql {
    type Change = PaymentMapping;

    const TABLES: &'static [&'static str] = &[ORDER_ID_TO_PAYMENT_ID];

    // DO NOTHING: the first payment authorized for an order keeps it, as in C#.
    async fn write(
        connection: &mut PgConnection,
        tenant: TenantId,
        mapping: &PaymentMapping,
    ) -> Result<Option<Notification>, sqlx::Error> {
        sqlx::query(
            "INSERT INTO read_models.order_id_to_payment_id (order_id, payment_id, tenant_id) \
             VALUES ($1, $2, $3) \
             ON CONFLICT (tenant_id, order_id) DO NOTHING",
        )
        .bind(mapping.order_id)
        .bind(mapping.payment_id)
        .bind(tenant.as_uuid())
        .execute(connection)
        .await?;
        Ok(None)
    }

    async fn rows(connection: &mut PgConnection) -> Result<Rows, sqlx::Error> {
        let records = sqlx::query(
            "SELECT tenant_id, order_id, payment_id FROM read_models.order_id_to_payment_id \
             ORDER BY tenant_id, order_id",
        )
        .fetch_all(connection)
        .await?;
        let rows = records
            .iter()
            .map(|record| {
                Ok(Row::from(PaymentRow {
                    tenant_id: record.try_get("tenant_id")?,
                    order_id: record.try_get("order_id")?,
                    payment_id: record.try_get("payment_id")?,
                }))
            })
            .collect::<Result<Vec<Row>, sqlx::Error>>()?;
        Ok(Rows::from([(ORDER_ID_TO_PAYMENT_ID.to_owned(), rows)]))
    }
}

/// The payment authorized for an order in a tenant, or `None` when the tenant authorized none.
pub async fn payment_for<'e>(
    executor: impl PgExecutor<'e>,
    tenant: TenantId,
    order_id: Uuid,
) -> Result<Option<Uuid>, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT payment_id FROM read_models.order_id_to_payment_id \
         WHERE order_id = $1 AND tenant_id = $2",
    )
    .bind(order_id)
    .bind(tenant.as_uuid())
    .fetch_optional(executor)
    .await
}
