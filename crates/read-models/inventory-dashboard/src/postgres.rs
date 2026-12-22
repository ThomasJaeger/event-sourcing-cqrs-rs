//! The dashboard's SQL over the shared schema: the C# statements' semantics, row for row.

use fulfillment::{InventoryAdjusted, InventoryCreated, InventoryReleased, InventoryReserved};
use kernel::{EventPayload, TenantId, Timestamp};
use projection::{Notification, Row, Rows};
use projection_postgres::{SqlTables, Timestamptz};
use sqlx::Row as _;
use sqlx::postgres::PgConnection;
use uuid::Uuid;

use crate::projection::{InventoryDashboardChange, ReservedLine, changed_by};
use crate::row::{DashboardRow, ReservationRow};
use crate::{INVENTORY_DASHBOARD, INVENTORY_RESERVATIONS};

/// The dashboard's tables in PostgreSQL, for a `PostgresProjectionStore`.
#[derive(Debug)]
pub struct InventoryDashboardSql;

impl SqlTables for InventoryDashboardSql {
    type Change = InventoryDashboardChange;

    const TABLES: &'static [&'static str] = &[INVENTORY_DASHBOARD, INVENTORY_RESERVATIONS];

    async fn write(
        connection: &mut PgConnection,
        tenant: TenantId,
        change: &InventoryDashboardChange,
    ) -> Result<Option<Notification>, sqlx::Error> {
        match change {
            InventoryDashboardChange::List {
                inventory_id,
                sku,
                last_updated_utc,
            } => list(connection, tenant, *inventory_id, sku, *last_updated_utc).await,
            InventoryDashboardChange::Adjust {
                inventory_id,
                delta,
                last_updated_utc,
            } => adjust(connection, tenant, *inventory_id, *delta, *last_updated_utc).await,
            InventoryDashboardChange::Reserve {
                line,
                quantity,
                reserved_utc,
                last_updated_utc,
            } => {
                reserve(
                    connection,
                    tenant,
                    *line,
                    *quantity,
                    *reserved_utc,
                    *last_updated_utc,
                )
                .await
            }
            InventoryDashboardChange::Release {
                line,
                last_updated_utc,
            } => release(connection, tenant, *line, *last_updated_utc).await,
        }
    }

    async fn rows(connection: &mut PgConnection) -> Result<Rows, sqlx::Error> {
        let inventories = dashboard_rows(&mut *connection).await?;
        let reservations = reservation_rows(connection).await?;
        Ok(Rows::from([
            (INVENTORY_DASHBOARD.to_owned(), inventories),
            (INVENTORY_RESERVATIONS.to_owned(), reservations),
        ]))
    }
}

// No conflict target: the insert gives way to the inventory's key and to the tenant's SKU alike,
// as C#'s does, so a second inventory created for a SKU never faults the projection. The
// quantities take their columns' default of zero.
async fn list(
    connection: &mut PgConnection,
    tenant: TenantId,
    inventory_id: Uuid,
    sku: &str,
    last_updated_utc: Timestamp,
) -> Result<Option<Notification>, sqlx::Error> {
    sqlx::query(
        "INSERT INTO read_models.inventory_dashboard \
             (inventory_id, sku, last_updated_utc, tenant_id) \
         VALUES ($1, $2, $3, $4) \
         ON CONFLICT DO NOTHING",
    )
    .bind(inventory_id)
    .bind(sku)
    .bind(Timestamptz(last_updated_utc))
    .bind(tenant.as_uuid())
    .execute(connection)
    .await?;
    Ok(Some(changed_by(InventoryCreated::EVENT_TYPE)))
}

// RETURNING names the row without a second read, and no row means nothing to tell anyone about.
// PostgreSQL refuses a sum outside the column's 32 bits.
async fn adjust(
    connection: &mut PgConnection,
    tenant: TenantId,
    inventory_id: Uuid,
    delta: i32,
    last_updated_utc: Timestamp,
) -> Result<Option<Notification>, sqlx::Error> {
    let sku: Option<String> = sqlx::query_scalar(
        "UPDATE read_models.inventory_dashboard \
         SET on_hand_quantity = on_hand_quantity + $1, last_updated_utc = $2 \
         WHERE inventory_id = $3 AND tenant_id = $4 \
         RETURNING sku",
    )
    .bind(delta)
    .bind(Timestamptz(last_updated_utc))
    .bind(inventory_id)
    .bind(tenant.as_uuid())
    .fetch_optional(connection)
    .await?;
    Ok(sku.map(|_| changed_by(InventoryAdjusted::EVENT_TYPE)))
}

// The stock reserved moves before the line is recorded, as C# orders the two statements, so a
// sum the column cannot hold fails the delivery before anything is recorded. A line already
// recorded keeps its first record.
async fn reserve(
    connection: &mut PgConnection,
    tenant: TenantId,
    line: ReservedLine,
    quantity: i32,
    reserved_utc: Timestamp,
    last_updated_utc: Timestamp,
) -> Result<Option<Notification>, sqlx::Error> {
    let listed = add_reserved(
        &mut *connection,
        tenant,
        line.inventory_id,
        quantity,
        last_updated_utc,
    )
    .await?;
    sqlx::query(
        "INSERT INTO read_models.inventory_reservations \
             (inventory_id, order_id, line_id, quantity, reserved_utc, tenant_id) \
         VALUES ($1, $2, $3, $4, $5, $6) \
         ON CONFLICT (tenant_id, inventory_id, order_id, line_id) DO NOTHING",
    )
    .bind(line.inventory_id)
    .bind(line.order_id)
    .bind(line.line_id)
    .bind(quantity)
    .bind(Timestamptz(reserved_utc))
    .bind(tenant.as_uuid())
    .execute(connection)
    .await?;
    Ok(listed.then(|| changed_by(InventoryReserved::EVENT_TYPE)))
}

// C# reads the line's record, moves the stock reserved and deletes the record: three statements
// in one transaction, kept as three here. Nothing can write between them: only this projection
// writes these tables, and every delivery to it holds its checkpoint row's lock.
async fn release(
    connection: &mut PgConnection,
    tenant: TenantId,
    line: ReservedLine,
    last_updated_utc: Timestamp,
) -> Result<Option<Notification>, sqlx::Error> {
    let recorded: Option<i32> = sqlx::query_scalar(
        "SELECT quantity FROM read_models.inventory_reservations \
         WHERE inventory_id = $1 AND order_id = $2 AND line_id = $3 AND tenant_id = $4",
    )
    .bind(line.inventory_id)
    .bind(line.order_id)
    .bind(line.line_id)
    .bind(tenant.as_uuid())
    .fetch_optional(&mut *connection)
    .await?;
    let Some(quantity) = recorded else {
        return Ok(None);
    };
    // C# negates the quantity unchecked, so the least integer stays itself, and PostgreSQL then
    // takes the sum as it takes C#'s: refused against reserved stock below zero, stored against
    // none.
    let listed = add_reserved(
        &mut *connection,
        tenant,
        line.inventory_id,
        quantity.wrapping_neg(),
        last_updated_utc,
    )
    .await?;
    sqlx::query(
        "DELETE FROM read_models.inventory_reservations \
         WHERE inventory_id = $1 AND order_id = $2 AND line_id = $3 AND tenant_id = $4",
    )
    .bind(line.inventory_id)
    .bind(line.order_id)
    .bind(line.line_id)
    .bind(tenant.as_uuid())
    .execute(connection)
    .await?;
    Ok(listed.then(|| changed_by(InventoryReleased::EVENT_TYPE)))
}

// Moves a listed inventory's stock reserved by `delta`. True when the tenant lists the inventory.
async fn add_reserved(
    connection: &mut PgConnection,
    tenant: TenantId,
    inventory_id: Uuid,
    delta: i32,
    last_updated_utc: Timestamp,
) -> Result<bool, sqlx::Error> {
    let sku: Option<String> = sqlx::query_scalar(
        "UPDATE read_models.inventory_dashboard \
         SET reserved_quantity = reserved_quantity + $1, last_updated_utc = $2 \
         WHERE inventory_id = $3 AND tenant_id = $4 \
         RETURNING sku",
    )
    .bind(delta)
    .bind(Timestamptz(last_updated_utc))
    .bind(inventory_id)
    .bind(tenant.as_uuid())
    .fetch_optional(connection)
    .await?;
    Ok(sku.is_some())
}

async fn dashboard_rows(connection: &mut PgConnection) -> Result<Vec<Row>, sqlx::Error> {
    let records = sqlx::query(
        "SELECT tenant_id, inventory_id, sku, on_hand_quantity, reserved_quantity, \
                last_updated_utc \
         FROM read_models.inventory_dashboard ORDER BY tenant_id, inventory_id",
    )
    .fetch_all(connection)
    .await?;
    records
        .iter()
        .map(|record| {
            Ok(Row::from(DashboardRow {
                tenant_id: record.try_get("tenant_id")?,
                inventory_id: record.try_get("inventory_id")?,
                sku: record.try_get("sku")?,
                on_hand_quantity: record.try_get("on_hand_quantity")?,
                reserved_quantity: record.try_get("reserved_quantity")?,
                last_updated_utc: record.try_get::<Timestamptz, _>("last_updated_utc")?.0,
            }))
        })
        .collect()
}

async fn reservation_rows(connection: &mut PgConnection) -> Result<Vec<Row>, sqlx::Error> {
    let records = sqlx::query(
        "SELECT tenant_id, inventory_id, order_id, line_id, quantity, reserved_utc \
         FROM read_models.inventory_reservations \
         ORDER BY tenant_id, inventory_id, order_id, line_id",
    )
    .fetch_all(connection)
    .await?;
    records
        .iter()
        .map(|record| {
            Ok(Row::from(ReservationRow {
                tenant_id: record.try_get("tenant_id")?,
                inventory_id: record.try_get("inventory_id")?,
                order_id: record.try_get("order_id")?,
                line_id: record.try_get("line_id")?,
                quantity: record.try_get("quantity")?,
                reserved_utc: record.try_get::<Timestamptz, _>("reserved_utc")?.0,
            }))
        })
        .collect()
}
