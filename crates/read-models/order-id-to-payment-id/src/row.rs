//! The lookup's rows as a reader of the table sees them, built here for both stores.

use projection::{Row, columns};
use uuid::Uuid;

/// A row of `read_models.order_id_to_payment_id`.
pub(crate) struct PaymentRow {
    pub(crate) tenant_id: Uuid,
    pub(crate) order_id: Uuid,
    pub(crate) payment_id: Uuid,
}

impl From<PaymentRow> for Row {
    fn from(row: PaymentRow) -> Self {
        Row::from_iter([
            ("tenant_id".to_owned(), columns::uuid_text(row.tenant_id)),
            ("order_id".to_owned(), columns::uuid_text(row.order_id)),
            ("payment_id".to_owned(), columns::uuid_text(row.payment_id)),
        ])
    }
}
