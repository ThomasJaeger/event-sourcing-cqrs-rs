//! The order list's rows as a reader of the tables sees them. Both stores build their rows here,
//! so the two agree on every column's name and text.

use kernel::Timestamp;
use projection::{Row, columns};
use serde_json::Value;
use uuid::Uuid;

/// A row of `read_models.order_list`.
pub(crate) struct OrderRow {
    pub(crate) tenant_id: Uuid,
    pub(crate) order_id: Uuid,
    pub(crate) customer_id: Uuid,
    pub(crate) status: String,
    /// The column's text, at its four places.
    pub(crate) total_amount: String,
    pub(crate) total_currency: String,
    pub(crate) placed_utc: Timestamp,
    pub(crate) last_updated_utc: Timestamp,
    pub(crate) is_returned: bool,
    pub(crate) returned_utc: Option<Timestamp>,
}

impl From<OrderRow> for Row {
    fn from(row: OrderRow) -> Self {
        Row::from_iter([
            column("tenant_id", columns::uuid_text(row.tenant_id)),
            column("order_id", columns::uuid_text(row.order_id)),
            column("customer_id", columns::uuid_text(row.customer_id)),
            column("status", Value::String(row.status)),
            column("total_amount", Value::String(row.total_amount)),
            column("total_currency", Value::String(row.total_currency)),
            column("placed_utc", columns::instant_text(row.placed_utc)),
            column(
                "last_updated_utc",
                columns::instant_text(row.last_updated_utc),
            ),
            column("is_returned", Value::Bool(row.is_returned)),
            column(
                "returned_utc",
                columns::nullable(row.returned_utc.map(columns::instant_text)),
            ),
        ])
    }
}

/// A row of `read_models.order_list_shipments`.
pub(crate) struct ShipmentRow {
    pub(crate) tenant_id: Uuid,
    pub(crate) shipment_id: Uuid,
    pub(crate) order_id: Uuid,
    pub(crate) scheduled_utc: Timestamp,
}

impl From<ShipmentRow> for Row {
    fn from(row: ShipmentRow) -> Self {
        Row::from_iter([
            column("tenant_id", columns::uuid_text(row.tenant_id)),
            column("shipment_id", columns::uuid_text(row.shipment_id)),
            column("order_id", columns::uuid_text(row.order_id)),
            column("scheduled_utc", columns::instant_text(row.scheduled_utc)),
        ])
    }
}

fn column(name: &str, value: Value) -> (String, Value) {
    (name.to_owned(), value)
}
