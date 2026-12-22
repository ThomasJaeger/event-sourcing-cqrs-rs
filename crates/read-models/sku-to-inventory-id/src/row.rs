//! The lookup's rows as a reader of the table sees them, built here for both stores.

use projection::{Row, columns};
use serde_json::Value;
use uuid::Uuid;

/// A row of `read_models.sku_to_inventory_id`.
pub(crate) struct SkuRow {
    pub(crate) tenant_id: Uuid,
    pub(crate) sku: String,
    pub(crate) inventory_id: Uuid,
}

impl From<SkuRow> for Row {
    fn from(row: SkuRow) -> Self {
        Row::from_iter([
            ("tenant_id".to_owned(), columns::uuid_text(row.tenant_id)),
            ("sku".to_owned(), Value::String(row.sku)),
            (
                "inventory_id".to_owned(),
                columns::uuid_text(row.inventory_id),
            ),
        ])
    }
}
