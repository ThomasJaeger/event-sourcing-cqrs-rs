//! The SKU lookup in memory, for its specification and for tests of what reads it.

use std::collections::BTreeMap;

use kernel::TenantId;
use projection::columns::ColumnError;
use projection::{Notification, Row, Rows, Tables};
use uuid::Uuid;

use crate::SKU_TO_INVENTORY_ID;
use crate::postgres::{SkuLookupError, refuse_a_blank_sku};
use crate::projection::SkuMapping;
use crate::row::SkuRow;

/// The table, keyed as its primary key is. A `String` orders by its bytes, as the PostgreSQL
/// rows are read under the "C" collation.
#[derive(Debug, Default)]
pub struct SkuToInventoryIdTables {
    inventories: BTreeMap<(TenantId, String), Uuid>,
}

impl SkuToInventoryIdTables {
    /// The inventory that holds a SKU in a tenant, as [`crate::inventory_for`] answers it from
    /// PostgreSQL: the SKU matched exactly as written, and a blank one refused.
    pub fn inventory_for(
        &self,
        tenant: TenantId,
        sku: &str,
    ) -> Result<Option<Uuid>, SkuLookupError> {
        refuse_a_blank_sku(sku)?;
        Ok(self.inventories.get(&(tenant, sku.to_owned())).copied())
    }
}

impl Tables for SkuToInventoryIdTables {
    type Change = SkuMapping;

    fn write(
        &mut self,
        tenant: TenantId,
        mapping: &SkuMapping,
    ) -> Result<Option<Notification>, ColumnError> {
        self.inventories
            .entry((tenant, mapping.sku.clone()))
            .or_insert(mapping.inventory_id);
        Ok(None)
    }

    fn rows(&self) -> Rows {
        let rows = self
            .inventories
            .iter()
            .map(|((tenant, sku), inventory_id)| {
                Row::from(SkuRow {
                    tenant_id: tenant.as_uuid(),
                    sku: sku.clone(),
                    inventory_id: *inventory_id,
                })
            })
            .collect();
        Rows::from([(SKU_TO_INVENTORY_ID.to_owned(), rows)])
    }
}
