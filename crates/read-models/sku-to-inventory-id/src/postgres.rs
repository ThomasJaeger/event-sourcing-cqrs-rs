//! The SKU lookup's SQL over the shared schema, and the query the workflows ask it.

use kernel::TenantId;
use projection::{Notification, Row, Rows};
use projection_postgres::SqlTables;
use sqlx::Row as _;
use sqlx::postgres::{PgConnection, PgExecutor};
use uuid::Uuid;

use crate::SKU_TO_INVENTORY_ID;
use crate::projection::SkuMapping;
use crate::row::SkuRow;

/// The SKU lookup's table in PostgreSQL, for a `PostgresProjectionStore`.
#[derive(Debug)]
pub struct SkuToInventoryIdSql;

impl SqlTables for SkuToInventoryIdSql {
    type Change = SkuMapping;

    const TABLES: &'static [&'static str] = &[SKU_TO_INVENTORY_ID];

    // DO NOTHING: the first inventory created for a SKU keeps it, as in C#.
    async fn write(
        connection: &mut PgConnection,
        tenant: TenantId,
        mapping: &SkuMapping,
    ) -> Result<Option<Notification>, sqlx::Error> {
        sqlx::query(
            "INSERT INTO read_models.sku_to_inventory_id (sku, inventory_id, tenant_id) \
             VALUES ($1, $2, $3) \
             ON CONFLICT (tenant_id, sku) DO NOTHING",
        )
        .bind(&mapping.sku)
        .bind(mapping.inventory_id)
        .bind(tenant.as_uuid())
        .execute(connection)
        .await?;
        Ok(None)
    }

    // The "C" collation orders the SKUs by their bytes whatever the database's default is, the
    // order the in-memory table keeps.
    async fn rows(connection: &mut PgConnection) -> Result<Rows, sqlx::Error> {
        let records = sqlx::query(
            "SELECT tenant_id, sku, inventory_id FROM read_models.sku_to_inventory_id \
             ORDER BY tenant_id, sku COLLATE \"C\"",
        )
        .fetch_all(connection)
        .await?;
        let rows = records
            .iter()
            .map(|record| {
                Ok(Row::from(SkuRow {
                    tenant_id: record.try_get("tenant_id")?,
                    sku: record.try_get("sku")?,
                    inventory_id: record.try_get("inventory_id")?,
                }))
            })
            .collect::<Result<Vec<Row>, sqlx::Error>>()?;
        Ok(Rows::from([(SKU_TO_INVENTORY_ID.to_owned(), rows)]))
    }
}

/// Why [`inventory_for`] could not answer.
#[derive(Debug, thiserror::Error)]
pub enum SkuLookupError {
    /// The SKU was empty or nothing but whitespace. No inventory holds such a SKU, so asking for
    /// one is a defect in the caller, and the lookup refuses it before it queries, as the C#
    /// lookup does, rather than answer that no inventory holds it.
    #[error("a SKU to look up must not be empty or whitespace")]
    BlankSku,
    /// PostgreSQL could not run the query.
    #[error("the SKU lookup query failed")]
    Storage(#[from] sqlx::Error),
}

pub(crate) fn refuse_a_blank_sku(sku: &str) -> Result<(), SkuLookupError> {
    // char::is_whitespace and .NET's char.IsWhiteSpace both test Unicode's White_Space set.
    if sku.chars().all(char::is_whitespace) {
        return Err(SkuLookupError::BlankSku);
    }
    Ok(())
}

/// The inventory that holds a SKU in a tenant, or `None` when the tenant created none for it.
/// The SKU matches exactly as written, case and surrounding spaces included, as the C# lookup
/// matches it. A blank SKU fails with [`SkuLookupError::BlankSku`] before any query runs.
pub async fn inventory_for<'e>(
    executor: impl PgExecutor<'e>,
    tenant: TenantId,
    sku: &str,
) -> Result<Option<Uuid>, SkuLookupError> {
    refuse_a_blank_sku(sku)?;
    let inventory = sqlx::query_scalar(
        "SELECT inventory_id FROM read_models.sku_to_inventory_id \
         WHERE sku = $1 AND tenant_id = $2",
    )
    .bind(sku)
    .bind(tenant.as_uuid())
    .fetch_optional(executor)
    .await?;
    Ok(inventory)
}
