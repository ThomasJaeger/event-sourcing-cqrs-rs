//! The meter's rows as a reader of the table sees them. Both stores build their rows here, so the
//! two agree on every column's name and text.

use kernel::Timestamp;
use projection::{Row, columns};
use serde_json::Value;
use uuid::Uuid;

/// A row of `read_models.order_throughput`.
pub(crate) struct BucketRow {
    pub(crate) tenant_id: Uuid,
    pub(crate) second_utc: Timestamp,
    pub(crate) count: i64,
}

impl From<BucketRow> for Row {
    fn from(row: BucketRow) -> Self {
        Row::from_iter([
            ("tenant_id".to_owned(), columns::uuid_text(row.tenant_id)),
            (
                "second_utc".to_owned(),
                columns::instant_text(row.second_utc),
            ),
            ("count".to_owned(), Value::from(row.count)),
        ])
    }
}
