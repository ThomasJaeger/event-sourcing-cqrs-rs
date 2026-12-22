//! The current roles' SQL over the shared schema, and the query the API asks it.

use std::collections::BTreeSet;

use access::Role;
use kernel::TenantId;
use projection::{Notification, Row, Rows};
use projection_postgres::SqlTables;
use sqlx::Row as _;
use sqlx::postgres::{PgConnection, PgExecutor};
use uuid::Uuid;

use crate::CURRENT_USER_ROLES;
use crate::projection::RoleChange;
use crate::row::RoleRow;

/// The current-roles table in PostgreSQL, for a `PostgresProjectionStore`.
#[derive(Debug)]
pub struct CurrentRolesSql;

impl SqlTables for CurrentRolesSql {
    type Change = RoleChange;

    const TABLES: &'static [&'static str] = &[CURRENT_USER_ROLES];

    // The SQL is C#'s: an assignment already held does nothing, and a revocation deletes the one
    // row it names, if there is one. The tenant is not written (C# ADR 0017).
    async fn write(
        connection: &mut PgConnection,
        _tenant: TenantId,
        change: &RoleChange,
    ) -> Result<Option<Notification>, sqlx::Error> {
        match *change {
            RoleChange::Assign { user_id, role } => {
                sqlx::query(
                    "INSERT INTO read_models.current_user_roles (user_id, role) \
                     VALUES ($1, $2) \
                     ON CONFLICT (user_id, role) DO NOTHING",
                )
                .bind(user_id)
                .bind(role.name())
                .execute(connection)
                .await?;
            }
            RoleChange::Revoke { user_id, role } => {
                sqlx::query(
                    "DELETE FROM read_models.current_user_roles \
                     WHERE user_id = $1 AND role = $2",
                )
                .bind(user_id)
                .bind(role.name())
                .execute(connection)
                .await?;
            }
        }
        Ok(None)
    }

    // The "C" collation orders the names by their bytes whatever the database's default is, the
    // order the in-memory table gives.
    async fn rows(connection: &mut PgConnection) -> Result<Rows, sqlx::Error> {
        let records = sqlx::query(
            "SELECT user_id, role FROM read_models.current_user_roles \
             ORDER BY user_id, role COLLATE \"C\"",
        )
        .fetch_all(connection)
        .await?;
        let rows = records
            .iter()
            .map(|record| {
                Ok(Row::from(RoleRow {
                    user_id: record.try_get("user_id")?,
                    role: record.try_get("role")?,
                }))
            })
            .collect::<Result<Vec<Row>, sqlx::Error>>()?;
        Ok(Rows::from([(CURRENT_USER_ROLES.to_owned(), rows)]))
    }
}

/// Why [`roles_for`] could not answer.
#[derive(Debug, thiserror::Error)]
pub enum RolesLookupError {
    /// A row names a role this edition does not define. Only the projection writes the table,
    /// and it writes only the roles it decoded, so such a row was written by hand or by a newer
    /// edition. The lookup refuses it rather than drop it, because a dropped role is a quiet
    /// change to what the user may do.
    #[error("user {user_id} holds a role named {role:?}, which names no role")]
    UnknownRole { user_id: Uuid, role: String },
    /// PostgreSQL could not run the query.
    #[error("the current-roles query failed")]
    Storage(#[from] sqlx::Error),
}

/// The roles a user holds now, as C#'s `GetRolesForUserAsync` reads them: the user's rows, each
/// named exactly as a role is. A user with no row holds no role.
pub async fn roles_for<'e>(
    executor: impl PgExecutor<'e>,
    user_id: Uuid,
) -> Result<BTreeSet<Role>, RolesLookupError> {
    let names: Vec<String> =
        sqlx::query_scalar("SELECT role FROM read_models.current_user_roles WHERE user_id = $1")
            .bind(user_id)
            .fetch_all(executor)
            .await?;
    names
        .into_iter()
        .map(|name| {
            Role::from_name(&name).ok_or(RolesLookupError::UnknownRole {
                user_id,
                role: name,
            })
        })
        .collect()
}
