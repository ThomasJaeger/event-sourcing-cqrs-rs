//! The summary's rows as a reader of the tables sees them. Both stores build their rows here, so
//! the two agree on every column's name and text.

use kernel::Timestamp;
use projection::{Row, columns};
use serde_json::Value;
use uuid::Uuid;

/// A row of `read_models.customer_summary`.
pub(crate) struct SummaryRow {
    pub(crate) tenant_id: Uuid,
    pub(crate) customer_id: Uuid,
    pub(crate) order_count: i32,
    /// The column's text, at its four places.
    pub(crate) lifetime_value_amount: String,
    pub(crate) lifetime_value_currency: String,
    pub(crate) last_order_utc: Timestamp,
    pub(crate) last_updated_utc: Timestamp,
}

impl From<SummaryRow> for Row {
    fn from(row: SummaryRow) -> Self {
        Row::from_iter([
            column("tenant_id", columns::uuid_text(row.tenant_id)),
            column("customer_id", columns::uuid_text(row.customer_id)),
            column("order_count", Value::from(row.order_count)),
            column(
                "lifetime_value_amount",
                Value::String(row.lifetime_value_amount),
            ),
            column(
                "lifetime_value_currency",
                Value::String(row.lifetime_value_currency),
            ),
            column("last_order_utc", columns::instant_text(row.last_order_utc)),
            column(
                "last_updated_utc",
                columns::instant_text(row.last_updated_utc),
            ),
        ])
    }
}

/// A row of `read_models.customer_summary_orders`.
pub(crate) struct OrderRecordRow {
    pub(crate) tenant_id: Uuid,
    pub(crate) customer_id: Uuid,
    pub(crate) order_id: Uuid,
    /// The column's text, at its four places.
    pub(crate) total_amount: String,
    pub(crate) total_currency: String,
    pub(crate) placed_utc: Timestamp,
}

impl From<OrderRecordRow> for Row {
    fn from(row: OrderRecordRow) -> Self {
        Row::from_iter([
            column("tenant_id", columns::uuid_text(row.tenant_id)),
            column("customer_id", columns::uuid_text(row.customer_id)),
            column("order_id", columns::uuid_text(row.order_id)),
            column("total_amount", Value::String(row.total_amount)),
            column("total_currency", Value::String(row.total_currency)),
            column("placed_utc", columns::instant_text(row.placed_utc)),
        ])
    }
}

fn column(name: &str, value: Value) -> (String, Value) {
    (name.to_owned(), value)
}
