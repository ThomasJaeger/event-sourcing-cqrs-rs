//! The dashboard as C#'s `IInventoryDashboardStore` reads it: every SKU a tenant lists, or the row
//! for one SKU.

use kernel::{TenantId, Timestamp};
use projection_postgres::Timestamptz;
use sqlx::Row as _;
use sqlx::postgres::{PgExecutor, PgRow};
use uuid::Uuid;

/// One SKU's stock as the dashboard shows it: C#'s `InventoryDashboardRow`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InventoryDashboardRow {
    pub inventory_id: Uuid,
    pub sku: String,
    pub on_hand_quantity: i32,
    pub reserved_quantity: i32,
    pub last_updated_utc: Timestamp,
}

/// Every SKU a tenant lists, from PostgreSQL: C#'s `GetAllAsync`, ordered as its statement orders
/// them, by SKU under the database's collation, so both editions list a shared database's rows in
/// one order. A tenant holds each SKU once, so the order is total.
pub async fn all<'e>(
    executor: impl PgExecutor<'e>,
    tenant: TenantId,
) -> Result<Vec<InventoryDashboardRow>, sqlx::Error> {
    let records = sqlx::query(
        "SELECT inventory_id, sku, on_hand_quantity, reserved_quantity, last_updated_utc \
         FROM read_models.inventory_dashboard WHERE tenant_id = $1 ORDER BY sku",
    )
    .bind(tenant.as_uuid())
    .fetch_all(executor)
    .await?;
    records.iter().map(read_row).collect()
}

/// The row that lists a SKU in a tenant, from PostgreSQL: C#'s `GetBySkuAsync`, the SKU matched
/// exactly as written.
pub async fn by_sku<'e>(
    executor: impl PgExecutor<'e>,
    tenant: TenantId,
    sku: &str,
) -> Result<Option<InventoryDashboardRow>, sqlx::Error> {
    let record = sqlx::query(
        "SELECT inventory_id, sku, on_hand_quantity, reserved_quantity, last_updated_utc \
         FROM read_models.inventory_dashboard WHERE sku = $1 AND tenant_id = $2",
    )
    .bind(sku)
    .bind(tenant.as_uuid())
    .fetch_optional(executor)
    .await?;
    record.as_ref().map(read_row).transpose()
}

fn read_row(record: &PgRow) -> Result<InventoryDashboardRow, sqlx::Error> {
    Ok(InventoryDashboardRow {
        inventory_id: record.try_get("inventory_id")?,
        sku: record.try_get("sku")?,
        on_hand_quantity: record.try_get("on_hand_quantity")?,
        reserved_quantity: record.try_get("reserved_quantity")?,
        last_updated_utc: record.try_get::<Timestamptz, _>("last_updated_utc")?.0,
    })
}
