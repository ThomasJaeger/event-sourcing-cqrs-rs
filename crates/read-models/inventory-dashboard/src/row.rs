//! The dashboard's rows as a reader of the tables sees them. Both stores build their rows here,
//! so the two agree on every column's name and text.

use kernel::Timestamp;
use projection::{Row, columns};
use serde_json::Value;
use uuid::Uuid;

/// A row of `read_models.inventory_dashboard`.
pub(crate) struct DashboardRow {
    pub(crate) tenant_id: Uuid,
    pub(crate) inventory_id: Uuid,
    pub(crate) sku: String,
    pub(crate) on_hand_quantity: i32,
    pub(crate) reserved_quantity: i32,
    pub(crate) last_updated_utc: Timestamp,
}

impl From<DashboardRow> for Row {
    fn from(row: DashboardRow) -> Self {
        Row::from_iter([
            column("tenant_id", columns::uuid_text(row.tenant_id)),
            column("inventory_id", columns::uuid_text(row.inventory_id)),
            column("sku", Value::String(row.sku)),
            column("on_hand_quantity", Value::from(row.on_hand_quantity)),
            column("reserved_quantity", Value::from(row.reserved_quantity)),
            column(
                "last_updated_utc",
                columns::instant_text(row.last_updated_utc),
            ),
        ])
    }
}

/// A row of `read_models.inventory_reservations`.
pub(crate) struct ReservationRow {
    pub(crate) tenant_id: Uuid,
    pub(crate) inventory_id: Uuid,
    pub(crate) order_id: Uuid,
    pub(crate) line_id: Uuid,
    pub(crate) quantity: i32,
    pub(crate) reserved_utc: Timestamp,
}

impl From<ReservationRow> for Row {
    fn from(row: ReservationRow) -> Self {
        Row::from_iter([
            column("tenant_id", columns::uuid_text(row.tenant_id)),
            column("inventory_id", columns::uuid_text(row.inventory_id)),
            column("order_id", columns::uuid_text(row.order_id)),
            column("line_id", columns::uuid_text(row.line_id)),
            column("quantity", Value::from(row.quantity)),
            column("reserved_utc", columns::instant_text(row.reserved_utc)),
        ])
    }
}

fn column(name: &str, value: Value) -> (String, Value) {
    (name.to_owned(), value)
}
