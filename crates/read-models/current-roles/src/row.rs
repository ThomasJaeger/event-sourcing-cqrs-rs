//! The read model's rows as a reader of the table sees them, built here for both stores.

use projection::{Row, columns};
use serde_json::Value;
use uuid::Uuid;

/// A row of `read_models.current_user_roles`: one role one user holds, by the role's name.
pub(crate) struct RoleRow {
    pub(crate) user_id: Uuid,
    pub(crate) role: String,
}

impl From<RoleRow> for Row {
    fn from(row: RoleRow) -> Self {
        Row::from_iter([
            ("user_id".to_owned(), columns::uuid_text(row.user_id)),
            ("role".to_owned(), Value::String(row.role)),
        ])
    }
}
