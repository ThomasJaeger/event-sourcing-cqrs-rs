//! The current-roles read model: the roles each user holds now. Pattern from Chapter 13.
//!
//! The API authorizes a request by the roles its actor holds. It never trusts roles a caller
//! claims, and it never loads the UserRoles aggregate to find them: it reads them here, as the C#
//! `CurrentRolesPrincipalFactory` does.
//!
//! [`CurrentRolesProjection`] adds a role when it is assigned and removes it when it is revoked.
//! [`CurrentRolesTables`] applies the changes in memory and [`CurrentRolesSql`] in PostgreSQL,
//! where [`roles_for`] answers the API. The behavior is specified in
//! `specs/read-models/current-roles.scenarios.json`.
//!
//! A role belongs to the user, not to the tenant the event was recorded under, so the table has
//! no tenant column (C# ADR 0017). The table stores each role by its name, as C# writes it.

mod memory;
mod postgres;
mod projection;
mod row;

pub use memory::CurrentRolesTables;
pub use postgres::{CurrentRolesSql, RolesLookupError, roles_for};
pub use projection::{CurrentRolesEvent, CurrentRolesProjection, RoleChange};

/// Each user's current roles, one row per role held.
pub const CURRENT_USER_ROLES: &str = "read_models.current_user_roles";
