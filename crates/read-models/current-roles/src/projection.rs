//! Which change each event makes to a user's current roles.

use access::{Role, RoleAssigned, RoleRevoked, UserRolesEvent};
use kernel::{CodecError, EventCodec, EventPayload};
use projection::{Delivery, ProjectedEvent, Projection};
use uuid::Uuid;

/// The current-roles projection. Its name is the C# projection's, so the two editions share one
/// checkpoint over one table.
#[derive(Debug)]
pub struct CurrentRolesProjection;

impl Projection for CurrentRolesProjection {
    const NAME: &'static str = "current-roles";

    type Event = CurrentRolesEvent;
    type Change = RoleChange;

    fn project(event: CurrentRolesEvent, _delivery: &Delivery) -> RoleChange {
        match event {
            CurrentRolesEvent::RoleAssigned(assigned) => RoleChange::Assign {
                user_id: assigned.user_id,
                role: assigned.role,
            },
            CurrentRolesEvent::RoleRevoked(revoked) => RoleChange::Revoke {
                user_id: revoked.user_id,
                role: revoked.role,
            },
        }
    }
}

/// A change to one user's current roles.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RoleChange {
    /// The user holds the role. A role already held stays one row.
    Assign { user_id: Uuid, role: Role },
    /// The user no longer holds the role. Revoking a role the user does not hold changes
    /// nothing.
    Revoke { user_id: Uuid, role: Role },
}

/// The events the read model reads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CurrentRolesEvent {
    RoleAssigned(RoleAssigned),
    RoleRevoked(RoleRevoked),
}

impl ProjectedEvent for CurrentRolesEvent {
    const EVENT_TYPES: &'static [&'static str] =
        &[RoleAssigned::EVENT_TYPE, RoleRevoked::EVENT_TYPE];

    fn current_version(event_type: &str) -> Option<u16> {
        match event_type {
            RoleAssigned::EVENT_TYPE => Some(RoleAssigned::VERSION),
            RoleRevoked::EVENT_TYPE => Some(RoleRevoked::VERSION),
            _ => None,
        }
    }

    // Read through the UserRoles aggregate's own codec. A role number that names no role fails
    // to decode there, so the projection stops at such an event instead of storing a role no
    // policy knows. C# would store the number as text; only an event written by hand can carry
    // one, because both aggregates refuse an undefined role.
    fn from_event(event_type: &str, version: u16, payload: &str) -> Result<Self, CodecError> {
        Ok(
            match UserRolesEvent::decode(event_type, version, payload)? {
                UserRolesEvent::RoleAssigned(assigned) => Self::RoleAssigned(assigned),
                UserRolesEvent::RoleRevoked(revoked) => Self::RoleRevoked(revoked),
            },
        )
    }

    fn event_type(&self) -> &'static str {
        match self {
            Self::RoleAssigned(_) => RoleAssigned::EVENT_TYPE,
            Self::RoleRevoked(_) => RoleRevoked::EVENT_TYPE,
        }
    }
}
