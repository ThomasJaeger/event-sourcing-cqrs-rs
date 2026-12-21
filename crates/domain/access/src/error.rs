//! The rules a UserRoles command can break. Each variant is one rule with a stable code; the
//! messages are the specification's text word for word.

use kernel::DomainError;
use uuid::Uuid;

use crate::role::Role;

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum UserRolesError {
    #[error("Cannot assign a role to an empty user id.")]
    EmptyId,
    #[error("User {user_id} already holds role {role}.")]
    RoleAlreadyHeld { user_id: Uuid, role: Role },
    #[error("User {user_id} does not hold role {role}.")]
    RoleNotHeld { user_id: Uuid, role: Role },
    #[error("UserRoles must be created before it can be changed.")]
    NotCreated,
}

impl DomainError for UserRolesError {
    fn code(&self) -> &'static str {
        match self {
            Self::EmptyId => "empty_id",
            Self::RoleAlreadyHeld { .. } => "role_already_held",
            Self::RoleNotHeld { .. } => "role_not_held",
            Self::NotCreated => "not_created",
        }
    }
}
