//! The requests UserRoles accepts. C# has no command records for roles: its bootstrap calls the
//! aggregate directly. These are the Rust names from `specs/access/model.md`, with fields in the
//! snake_case form every stored payload uses.
//!
//! Unknown fields are refused: a request that carries a field the command does not have was
//! written against a different contract, and guessing at its meaning is worse than saying so.

use kernel::codec::{decode_command, encode_command, hyphenated};
use kernel::{CodecError, Command, CommandBody};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::role::Role;

/// Every command the UserRoles aggregate decides on.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum UserRolesCommand {
    AssignRole(AssignRole),
    RevokeRole(RevokeRole),
}

/// Gives a user a role. The first assignment opens the user's record, so there is no separate
/// command to create one.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AssignRole {
    #[serde(deserialize_with = "hyphenated")]
    pub user_id: Uuid,
    pub role: Role,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RevokeRole {
    #[serde(deserialize_with = "hyphenated")]
    pub user_id: Uuid,
    pub role: Role,
}

impl Command for UserRolesCommand {
    const TYPE_NAMESPACE: &'static str = "EventSourcingCqrs.Application.Commands.Access";

    const COMMAND_TYPES: &'static [&'static str] = &["AssignRole", "RevokeRole"];

    fn command_type(&self) -> &'static str {
        match self {
            Self::AssignRole(_) => "AssignRole",
            Self::RevokeRole(_) => "RevokeRole",
        }
    }

    fn aggregate_id(&self) -> Uuid {
        match self {
            Self::AssignRole(command) => command.user_id,
            Self::RevokeRole(command) => command.user_id,
        }
    }

    fn decode(command_type: &str, payload: impl CommandBody) -> Result<Self, CodecError> {
        let command = match command_type {
            "AssignRole" => Self::AssignRole(decode_command(command_type, payload)?),
            "RevokeRole" => Self::RevokeRole(decode_command(command_type, payload)?),
            _ => {
                return Err(CodecError::UnknownCommandType {
                    command_type: command_type.to_owned(),
                });
            }
        };
        Ok(command)
    }

    fn encode(&self) -> Result<String, CodecError> {
        match self {
            Self::AssignRole(command) => encode_command("AssignRole", command),
            Self::RevokeRole(command) => encode_command("RevokeRole", command),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Hotspot 2 in model.md: this rule has no scenario, because a specification can only hold
    // commands that decode. The refusal happens here, before any decision.
    #[test]
    fn a_role_number_that_names_no_role_never_reaches_the_aggregate() {
        let payload = r#"{"user_id":"c5e8a2d1-7f3b-4c69-a0e4-9d2b6f81c7a3","role":4}"#;
        assert!(matches!(
            UserRolesCommand::decode("AssignRole", payload),
            Err(CodecError::MalformedCommand { .. })
        ));
    }
}
