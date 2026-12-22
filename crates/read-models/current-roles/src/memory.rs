//! The current roles in memory, for the read model's specification and for tests of what reads
//! it.

use std::collections::BTreeSet;

use access::Role;
use kernel::TenantId;
use projection::columns::ColumnError;
use projection::{Notification, Row, Rows, Tables};
use uuid::Uuid;

use crate::CURRENT_USER_ROLES;
use crate::projection::RoleChange;
use crate::row::RoleRow;

/// The table, keyed as its primary key is: a user and a role.
#[derive(Debug, Default)]
pub struct CurrentRolesTables {
    held: BTreeSet<(Uuid, Role)>,
}

impl CurrentRolesTables {
    /// The roles a user holds now, as [`crate::roles_for`] answers it from PostgreSQL. A user
    /// with no row holds no role.
    pub fn roles_for(&self, user_id: Uuid) -> BTreeSet<Role> {
        self.held
            .iter()
            .filter(|(holder, _)| *holder == user_id)
            .map(|(_, role)| *role)
            .collect()
    }
}

// The tenant is not written: a role belongs to the user in every tenant.
impl Tables for CurrentRolesTables {
    type Change = RoleChange;

    fn write(
        &mut self,
        _tenant: TenantId,
        change: &RoleChange,
    ) -> Result<Option<Notification>, ColumnError> {
        match *change {
            RoleChange::Assign { user_id, role } => {
                self.held.insert((user_id, role));
            }
            RoleChange::Revoke { user_id, role } => {
                self.held.remove(&(user_id, role));
            }
        }
        Ok(None)
    }

    // PostgreSQL orders the rows by user and then by the role's name under the "C" collation,
    // its bytes. The set orders a user's roles by number, so the names are sorted here.
    fn rows(&self) -> Rows {
        let mut held: Vec<(Uuid, &'static str)> = self
            .held
            .iter()
            .map(|(user_id, role)| (*user_id, role.name()))
            .collect();
        held.sort_unstable();
        let rows = held
            .into_iter()
            .map(|(user_id, role)| {
                Row::from(RoleRow {
                    user_id,
                    role: role.to_owned(),
                })
            })
            .collect();
        Rows::from([(CURRENT_USER_ROLES.to_owned(), rows)])
    }
}
