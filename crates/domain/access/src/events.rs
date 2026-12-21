//! The facts the UserRoles aggregate records. Storage names, schema versions and field order match
//! the C# fixtures exactly, so either implementation reads what the other wrote (ADR 0001).
//!
//! Neither event carries a timestamp. The time of a change is on the event's metadata.

use kernel::codec::{decode_payload, encode_payload};
use kernel::{CodecError, EventCodec, EventPayload};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::role::Role;

/// Every event the UserRoles aggregate records, one variant per storage name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum UserRolesEvent {
    RoleAssigned(RoleAssigned),
    RoleRevoked(RoleRevoked),
}

/// A user was given a role. The first one opens the user's record.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoleAssigned {
    pub user_id: Uuid,
    pub role: Role,
}

impl EventPayload for RoleAssigned {
    const EVENT_TYPE: &'static str = "RoleAssigned";
    const VERSION: u16 = 1;
}

/// A user lost a role. The record stays open even when no role is left.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoleRevoked {
    pub user_id: Uuid,
    pub role: Role,
}

impl EventPayload for RoleRevoked {
    const EVENT_TYPE: &'static str = "RoleRevoked";
    const VERSION: u16 = 1;
}

impl EventCodec for UserRolesEvent {
    const EVENT_TYPES: &'static [&'static str] =
        &[RoleAssigned::EVENT_TYPE, RoleRevoked::EVENT_TYPE];

    fn event_type(&self) -> &'static str {
        match self {
            Self::RoleAssigned(_) => RoleAssigned::EVENT_TYPE,
            Self::RoleRevoked(_) => RoleRevoked::EVENT_TYPE,
        }
    }

    fn event_version(&self) -> u16 {
        match self {
            Self::RoleAssigned(_) => RoleAssigned::VERSION,
            Self::RoleRevoked(_) => RoleRevoked::VERSION,
        }
    }

    fn encode(&self) -> Result<String, CodecError> {
        match self {
            Self::RoleAssigned(event) => encode_payload(event),
            Self::RoleRevoked(event) => encode_payload(event),
        }
    }

    fn decode(event_type: &str, version: u16, payload: &str) -> Result<Self, CodecError> {
        let event = match (event_type, version) {
            (RoleAssigned::EVENT_TYPE, RoleAssigned::VERSION) => {
                Self::RoleAssigned(decode_payload(event_type, version, payload)?)
            }
            (RoleRevoked::EVENT_TYPE, RoleRevoked::VERSION) => {
                Self::RoleRevoked(decode_payload(event_type, version, payload)?)
            }
            _ => return Err(unknown(event_type, version)),
        };
        Ok(event)
    }

    fn current_version(event_type: &str) -> Option<u16> {
        match event_type {
            RoleAssigned::EVENT_TYPE => Some(RoleAssigned::VERSION),
            RoleRevoked::EVENT_TYPE => Some(RoleRevoked::VERSION),
            _ => None,
        }
    }
}

fn unknown(event_type: &str, version: u16) -> CodecError {
    match UserRolesEvent::current_version(event_type) {
        Some(_) => CodecError::UnknownSchemaVersion {
            event_type: event_type.to_owned(),
            version,
        },
        None => CodecError::UnknownEventType {
            event_type: event_type.to_owned(),
        },
    }
}
