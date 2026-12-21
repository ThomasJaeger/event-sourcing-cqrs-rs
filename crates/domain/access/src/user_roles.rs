//! The UserRoles aggregate. Patterns from Chapters 7 and 9.

use std::collections::BTreeSet;

use kernel::{Aggregate, DecisionContext, EventCodec, StreamPrefix, UnexpectedEvent};
use uuid::Uuid;

use crate::commands::{AssignRole, UserRolesCommand};
use crate::error::UserRolesError;
use crate::events::{RoleAssigned, RoleRevoked, UserRolesEvent};
use crate::role::Role;

/// The roles one user holds, as far as its decisions need to know them.
///
/// Who changed a role and when live in the event metadata; no decision here reads them, so they
/// are not kept.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct UserRoles {
    record: Option<Record>,
}

/// A user's record: opened by the first assignment, kept after every role is revoked.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Record {
    user_id: Uuid,
    held: BTreeSet<Role>,
}

impl Aggregate for UserRoles {
    const NAME: &'static str = "UserRoles";
    const STREAM_PREFIX: StreamPrefix = StreamPrefix::aggregate("userroles");

    type Command = UserRolesCommand;
    type Event = UserRolesEvent;
    type Error = UserRolesError;

    // The events carry no timestamp. The time of a change is on its metadata, which the handler
    // stamps, so no decision here reads the context.
    fn decide(
        &self,
        command: &UserRolesCommand,
        _context: &DecisionContext,
    ) -> Result<Vec<UserRolesEvent>, UserRolesError> {
        let event = match command {
            UserRolesCommand::AssignRole(assign) => self.assign(assign)?,
            UserRolesCommand::RevokeRole(revoke) => self.record()?.revoke(revoke.role)?,
        };
        Ok(vec![event])
    }

    fn evolve(&mut self, event: &UserRolesEvent) -> Result<(), UnexpectedEvent> {
        match &mut self.record {
            Some(record) => {
                record.apply(event);
                Ok(())
            }
            // RoleAssigned both opens the record and adds to it, so no event is ever a second
            // creation. Any other event before the first assignment is a change before creation.
            None => match event {
                UserRolesEvent::RoleAssigned(assigned) => {
                    self.record = Some(Record::from(assigned));
                    Ok(())
                }
                _ => Err(unexpected(event, "the user has never been assigned a role")),
            },
        }
    }
}

impl UserRoles {
    // The first assignment opens the record, so an assignment needs no record to exist. The nil
    // id is checked before anything the user holds: it is wrong whatever the record says.
    fn assign(&self, command: &AssignRole) -> Result<UserRolesEvent, UserRolesError> {
        if command.user_id.is_nil() {
            return Err(UserRolesError::EmptyId);
        }
        match &self.record {
            Some(record) => record.assign(command.role),
            None => Ok(UserRolesEvent::RoleAssigned(RoleAssigned {
                user_id: command.user_id,
                role: command.role,
            })),
        }
    }

    fn record(&self) -> Result<&Record, UserRolesError> {
        self.record.as_ref().ok_or(UserRolesError::NotCreated)
    }
}

impl Record {
    fn assign(&self, role: Role) -> Result<UserRolesEvent, UserRolesError> {
        if self.held.contains(&role) {
            return Err(UserRolesError::RoleAlreadyHeld {
                user_id: self.user_id,
                role,
            });
        }
        Ok(UserRolesEvent::RoleAssigned(RoleAssigned {
            user_id: self.user_id,
            role,
        }))
    }

    fn revoke(&self, role: Role) -> Result<UserRolesEvent, UserRolesError> {
        if !self.held.contains(&role) {
            return Err(UserRolesError::RoleNotHeld {
                user_id: self.user_id,
                role,
            });
        }
        Ok(UserRolesEvent::RoleRevoked(RoleRevoked {
            user_id: self.user_id,
            role,
        }))
    }

    // History is read as written (model.md, hotspot 4). Assigning a role already held or revoking
    // one not held changes nothing on replay; the rules that refuse them guard new commands only.
    fn apply(&mut self, event: &UserRolesEvent) {
        match event {
            UserRolesEvent::RoleAssigned(assigned) => {
                self.held.insert(assigned.role);
            }
            UserRolesEvent::RoleRevoked(revoked) => {
                self.held.remove(&revoked.role);
            }
        }
    }
}

impl From<&RoleAssigned> for Record {
    fn from(event: &RoleAssigned) -> Self {
        Self {
            user_id: event.user_id,
            held: BTreeSet::from([event.role]),
        }
    }
}

fn unexpected(event: &UserRolesEvent, reason: &'static str) -> UnexpectedEvent {
    UnexpectedEvent {
        aggregate: UserRoles::NAME,
        event_type: event.event_type(),
        reason,
    }
}

// A specification holds only histories that replay, so the one history `evolve` refuses is pinned
// here. So is model.md's hotspot 4: no scenario's history repeats an assignment or revokes a role
// the user does not hold.
#[cfg(test)]
mod tests {
    use super::*;

    const USER: Uuid = Uuid::from_u128(0xc5e8_a2d1_7f3b_4c69_a0e4_9d2b_6f81_c7a3);

    fn assigned(role: Role) -> UserRolesEvent {
        UserRolesEvent::RoleAssigned(RoleAssigned {
            user_id: USER,
            role,
        })
    }

    fn revoked(role: Role) -> UserRolesEvent {
        UserRolesEvent::RoleRevoked(RoleRevoked {
            user_id: USER,
            role,
        })
    }

    fn replay(history: &[UserRolesEvent]) -> Result<UserRoles, UnexpectedEvent> {
        let mut state = UserRoles::default();
        for event in history {
            state.evolve(event)?;
        }
        Ok(state)
    }

    #[test]
    fn replaying_an_assignment_of_a_role_already_held_changes_nothing() {
        let once = replay(&[assigned(Role::Admin)]).unwrap();
        let twice = replay(&[assigned(Role::Admin), assigned(Role::Admin)]).unwrap();
        assert_eq!(twice, once);
    }

    #[test]
    fn replaying_a_revocation_of_a_role_not_held_changes_nothing() {
        let before = replay(&[assigned(Role::Customer)]).unwrap();
        let after = replay(&[assigned(Role::Customer), revoked(Role::Admin)]).unwrap();
        assert_eq!(after, before);
    }

    #[test]
    fn a_revocation_before_any_assignment_is_a_corrupt_history() {
        assert!(matches!(
            replay(&[revoked(Role::Admin)]),
            Err(UnexpectedEvent {
                aggregate: "UserRoles",
                event_type: "RoleRevoked",
                ..
            })
        ));
    }
}
