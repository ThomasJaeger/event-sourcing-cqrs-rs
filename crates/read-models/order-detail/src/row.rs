//! The order detail's rows as a reader of the tables sees them. Both stores build their rows
//! here, so the two agree on every column's name and text.

use kernel::Timestamp;
use projection::{Row, columns};
use serde_json::Value;
use uuid::Uuid;

/// A row of `read_models.order_detail`. A column that is null until some event sets it is
/// `None`, and the amount and every address part are their column's text.
pub(crate) struct HeaderRow {
    pub(crate) tenant_id: Uuid,
    pub(crate) order_id: Uuid,
    pub(crate) customer_id: Uuid,
    pub(crate) status: String,
    pub(crate) placed_utc: Option<Timestamp>,
    pub(crate) shipped_utc: Option<Timestamp>,
    pub(crate) cancelled_utc: Option<Timestamp>,
    pub(crate) completed_utc: Option<Timestamp>,
    pub(crate) returned_utc: Option<Timestamp>,
    pub(crate) total_amount: Option<String>,
    pub(crate) total_currency: Option<String>,
    pub(crate) shipping_address_street: Option<String>,
    pub(crate) shipping_address_city: Option<String>,
    pub(crate) shipping_address_postal_code: Option<String>,
    pub(crate) shipping_address_country: Option<String>,
    pub(crate) last_updated_utc: Timestamp,
}

impl From<HeaderRow> for Row {
    fn from(row: HeaderRow) -> Self {
        Row::from_iter([
            column("tenant_id", columns::uuid_text(row.tenant_id)),
            column("order_id", columns::uuid_text(row.order_id)),
            column("customer_id", columns::uuid_text(row.customer_id)),
            column("status", Value::String(row.status)),
            column("placed_utc", instant(row.placed_utc)),
            column("shipped_utc", instant(row.shipped_utc)),
            column("cancelled_utc", instant(row.cancelled_utc)),
            column("completed_utc", instant(row.completed_utc)),
            column("returned_utc", instant(row.returned_utc)),
            column("total_amount", text(row.total_amount)),
            column("total_currency", text(row.total_currency)),
            column("shipping_address_street", text(row.shipping_address_street)),
            column("shipping_address_city", text(row.shipping_address_city)),
            column(
                "shipping_address_postal_code",
                text(row.shipping_address_postal_code),
            ),
            column(
                "shipping_address_country",
                text(row.shipping_address_country),
            ),
            column(
                "last_updated_utc",
                columns::instant_text(row.last_updated_utc),
            ),
        ])
    }
}

/// A row of `read_models.order_detail_lines`.
pub(crate) struct LineRow {
    pub(crate) tenant_id: Uuid,
    pub(crate) order_id: Uuid,
    pub(crate) line_id: Uuid,
    pub(crate) sku: String,
    pub(crate) quantity: i32,
    /// The column's text, at its four places.
    pub(crate) unit_price_amount: String,
    pub(crate) unit_price_currency: String,
}

impl From<LineRow> for Row {
    fn from(row: LineRow) -> Self {
        Row::from_iter([
            column("tenant_id", columns::uuid_text(row.tenant_id)),
            column("order_id", columns::uuid_text(row.order_id)),
            column("line_id", columns::uuid_text(row.line_id)),
            column("sku", Value::String(row.sku)),
            column("quantity", Value::from(row.quantity)),
            column("unit_price_amount", Value::String(row.unit_price_amount)),
            column(
                "unit_price_currency",
                Value::String(row.unit_price_currency),
            ),
        ])
    }
}

/// A row of `read_models.order_detail_timeline`.
pub(crate) struct TimelineRow {
    pub(crate) tenant_id: Uuid,
    pub(crate) order_id: Uuid,
    pub(crate) global_position: i64,
    pub(crate) event_type: String,
    pub(crate) occurred_utc: Timestamp,
    /// The payload as PostgreSQL prints the `JSONB` it stored.
    pub(crate) payload: String,
}

impl From<TimelineRow> for Row {
    fn from(row: TimelineRow) -> Self {
        Row::from_iter([
            column("tenant_id", columns::uuid_text(row.tenant_id)),
            column("order_id", columns::uuid_text(row.order_id)),
            column("global_position", Value::from(row.global_position)),
            column("event_type", Value::String(row.event_type)),
            column("occurred_utc", columns::instant_text(row.occurred_utc)),
            column("payload", Value::String(row.payload)),
        ])
    }
}

/// A row of `read_models.order_detail_shipments` or `read_models.order_detail_payments`: which
/// order a shipment or a payment belongs to, and when it was scheduled or authorized.
pub(crate) struct RecordRow {
    pub(crate) tenant_id: Uuid,
    pub(crate) id_column: &'static str,
    pub(crate) id: Uuid,
    pub(crate) order_id: Uuid,
    pub(crate) at_column: &'static str,
    pub(crate) at: Timestamp,
}

impl From<RecordRow> for Row {
    fn from(row: RecordRow) -> Self {
        Row::from_iter([
            column("tenant_id", columns::uuid_text(row.tenant_id)),
            column(row.id_column, columns::uuid_text(row.id)),
            column("order_id", columns::uuid_text(row.order_id)),
            column(row.at_column, columns::instant_text(row.at)),
        ])
    }
}

/// The shipment record's columns.
pub(crate) const SHIPMENT_ID: &str = "shipment_id";
pub(crate) const SCHEDULED_UTC: &str = "scheduled_utc";

/// The payment record's columns.
pub(crate) const PAYMENT_ID: &str = "payment_id";
pub(crate) const AUTHORIZED_UTC: &str = "authorized_utc";

fn instant(value: Option<Timestamp>) -> Value {
    columns::nullable(value.map(columns::instant_text))
}

fn text(value: Option<String>) -> Value {
    columns::nullable(value.map(Value::String))
}

fn column(name: &str, value: Value) -> (String, Value) {
    (name.to_owned(), value)
}
