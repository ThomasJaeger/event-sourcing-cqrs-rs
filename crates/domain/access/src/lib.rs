//! The Access bounded context: the roles each user holds, assigned and revoked as events so every
//! change to who may do what is on record. One aggregate, UserRoles.
//!
//! The behavior is specified in `specs/access/user-roles.scenarios.json` and
//! `specs/access/model.md`.

mod commands;
mod error;
mod events;
mod role;
mod user_roles;

pub use commands::{AssignRole, RevokeRole, UserRolesCommand};
pub use error::UserRolesError;
pub use events::{RoleAssigned, RoleRevoked, UserRolesEvent};
pub use role::Role;
pub use user_roles::UserRoles;
