//! The order list's SQL over the shared schema: the C# statements' semantics, row for row.

use fulfillment::ShipmentReturned;
use kernel::{EventPayload, TenantId, Timestamp};
use projection::{Notification, Row, Rows};
use projection_postgres::{SqlTables, Timestamptz};
use sales::{OrderPlaced, OrderStatus};
use sqlx::Row as _;
use sqlx::postgres::PgConnection;
use uuid::Uuid;

use crate::projection::{ListedOrder, Milestone, OrderListChange};
use crate::row::{OrderRow, ShipmentRow};
use crate::{ORDER_LIST, ORDER_LIST_SHIPMENTS};

/// The order list's tables in PostgreSQL, for a `PostgresProjectionStore`.
#[derive(Debug)]
pub struct OrderListSql;

impl SqlTables for OrderListSql {
    type Change = OrderListChange;

    const TABLES: &'static [&'static str] = &[ORDER_LIST, ORDER_LIST_SHIPMENTS];

    async fn write(
        connection: &mut PgConnection,
        tenant: TenantId,
        change: &OrderListChange,
    ) -> Result<Option<Notification>, sqlx::Error> {
        match change {
            OrderListChange::List(order) => list(connection, tenant, order).await,
            OrderListChange::Reach {
                order_id,
                milestone,
                last_updated_utc,
            } => reach(connection, tenant, *order_id, *milestone, *last_updated_utc).await,
            OrderListChange::RecordShipment {
                shipment_id,
                order_id,
                scheduled_utc,
            } => record_shipment(connection, tenant, *shipment_id, *order_id, *scheduled_utc).await,
            OrderListChange::MarkReturned {
                shipment_id,
                returned_utc,
                last_updated_utc,
            } => {
                mark_returned(
                    connection,
                    tenant,
                    *shipment_id,
                    *returned_utc,
                    *last_updated_utc,
                )
                .await
            }
        }
    }

    async fn rows(connection: &mut PgConnection) -> Result<Rows, sqlx::Error> {
        let orders = order_rows(&mut *connection).await?;
        let shipments = shipment_rows(connection).await?;
        Ok(Rows::from([
            (ORDER_LIST.to_owned(), orders),
            (ORDER_LIST_SHIPMENTS.to_owned(), shipments),
        ]))
    }
}

// DO NOTHING, never DO UPDATE: a placement delivered after the order shipped must not reset it
// to Placed. PostgreSQL rounds the total to the column's four places, half away from zero, and
// refuses one too large before it looks for the existing row.
async fn list(
    connection: &mut PgConnection,
    tenant: TenantId,
    order: &ListedOrder,
) -> Result<Option<Notification>, sqlx::Error> {
    sqlx::query(
        "INSERT INTO read_models.order_list \
             (order_id, customer_id, status, total_amount, total_currency, \
              placed_utc, last_updated_utc, tenant_id) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8) \
         ON CONFLICT (tenant_id, order_id) DO NOTHING",
    )
    .bind(order.order_id)
    .bind(order.customer_id)
    .bind(OrderStatus::Placed.to_string())
    .bind(order.total.amount())
    .bind(order.total.currency().to_string())
    .bind(Timestamptz(order.placed_utc))
    .bind(Timestamptz(order.last_updated_utc))
    .bind(tenant.as_uuid())
    .execute(connection)
    .await?;
    Ok(Some(Notification {
        resource_id: order.customer_id.to_string(),
        event_name: OrderPlaced::EVENT_TYPE,
    }))
}

// RETURNING names the row's customer without a second read, and no row means no order to tell
// anyone about.
async fn reach(
    connection: &mut PgConnection,
    tenant: TenantId,
    order_id: Uuid,
    milestone: Milestone,
    last_updated_utc: Timestamp,
) -> Result<Option<Notification>, sqlx::Error> {
    let customer: Option<Uuid> = sqlx::query_scalar(
        "UPDATE read_models.order_list \
         SET status = $1, last_updated_utc = $2 \
         WHERE order_id = $3 AND tenant_id = $4 \
         RETURNING customer_id",
    )
    .bind(milestone.status().to_string())
    .bind(Timestamptz(last_updated_utc))
    .bind(order_id)
    .bind(tenant.as_uuid())
    .fetch_optional(connection)
    .await?;
    Ok(customer.map(|customer_id| Notification {
        resource_id: customer_id.to_string(),
        event_name: milestone.event_type(),
    }))
}

async fn record_shipment(
    connection: &mut PgConnection,
    tenant: TenantId,
    shipment_id: Uuid,
    order_id: Uuid,
    scheduled_utc: Timestamp,
) -> Result<Option<Notification>, sqlx::Error> {
    sqlx::query(
        "INSERT INTO read_models.order_list_shipments \
             (shipment_id, order_id, scheduled_utc, tenant_id) \
         VALUES ($1, $2, $3, $4) \
         ON CONFLICT (tenant_id, shipment_id) DO NOTHING",
    )
    .bind(shipment_id)
    .bind(order_id)
    .bind(Timestamptz(scheduled_utc))
    .bind(tenant.as_uuid())
    .execute(connection)
    .await?;
    Ok(None)
}

// C# reads the shipment's order and then updates it, two statements in one transaction. The
// subquery does both in one, with the same answer when either row is missing: no row updated.
// The two shapes agree because nothing can write between C#'s statements: only this projection
// writes these tables, and every delivery to it holds its checkpoint row's lock.
async fn mark_returned(
    connection: &mut PgConnection,
    tenant: TenantId,
    shipment_id: Uuid,
    returned_utc: Timestamp,
    last_updated_utc: Timestamp,
) -> Result<Option<Notification>, sqlx::Error> {
    let customer: Option<Uuid> = sqlx::query_scalar(
        "UPDATE read_models.order_list \
         SET is_returned = true, returned_utc = $1, last_updated_utc = $2 \
         WHERE tenant_id = $3 \
           AND order_id = (SELECT order_id FROM read_models.order_list_shipments \
                           WHERE tenant_id = $3 AND shipment_id = $4) \
         RETURNING customer_id",
    )
    .bind(Timestamptz(returned_utc))
    .bind(Timestamptz(last_updated_utc))
    .bind(tenant.as_uuid())
    .bind(shipment_id)
    .fetch_optional(connection)
    .await?;
    Ok(customer.map(|customer_id| Notification {
        resource_id: customer_id.to_string(),
        event_name: ShipmentReturned::EVENT_TYPE,
    }))
}

async fn order_rows(connection: &mut PgConnection) -> Result<Vec<Row>, sqlx::Error> {
    let records = sqlx::query(
        "SELECT tenant_id, order_id, customer_id, status, total_amount::text AS total_amount, \
                total_currency, placed_utc, last_updated_utc, is_returned, returned_utc \
         FROM read_models.order_list ORDER BY tenant_id, order_id",
    )
    .fetch_all(connection)
    .await?;
    records
        .iter()
        .map(|record| {
            Ok(Row::from(OrderRow {
                tenant_id: record.try_get("tenant_id")?,
                order_id: record.try_get("order_id")?,
                customer_id: record.try_get("customer_id")?,
                status: record.try_get("status")?,
                total_amount: record.try_get("total_amount")?,
                total_currency: record.try_get("total_currency")?,
                placed_utc: record.try_get::<Timestamptz, _>("placed_utc")?.0,
                last_updated_utc: record.try_get::<Timestamptz, _>("last_updated_utc")?.0,
                is_returned: record.try_get("is_returned")?,
                returned_utc: record
                    .try_get::<Option<Timestamptz>, _>("returned_utc")?
                    .map(|Timestamptz(returned)| returned),
            }))
        })
        .collect()
}

async fn shipment_rows(connection: &mut PgConnection) -> Result<Vec<Row>, sqlx::Error> {
    let records = sqlx::query(
        "SELECT tenant_id, shipment_id, order_id, scheduled_utc \
         FROM read_models.order_list_shipments ORDER BY tenant_id, shipment_id",
    )
    .fetch_all(connection)
    .await?;
    records
        .iter()
        .map(|record| {
            Ok(Row::from(ShipmentRow {
                tenant_id: record.try_get("tenant_id")?,
                shipment_id: record.try_get("shipment_id")?,
                order_id: record.try_get("order_id")?,
                scheduled_utc: record.try_get::<Timestamptz, _>("scheduled_utc")?.0,
            }))
        })
        .collect()
}
