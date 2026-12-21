# Access: the UserRoles Model

This is the design-level event storming result for the Access context, written down as text. The
behavior itself is specified in `user-roles.scenarios.json`, which is authoritative: where this
file and the specification disagree, the specification wins and this file gets corrected.

**UserRoles** is the set of roles one user holds. Every assignment and revocation is an event, so
who was granted what, and when it changed, is answered by the same store as every other change.
Authorization at runtime reads a projection of these events, never the aggregate.

## The process

An administrator assigns roles to users and revokes them. The first assignment opens the user's
record. A user can hold several roles, each at most once.

| From | Command | To | Records |
| --- | --- | --- | --- |
| nothing | `AssignRole` | Created | `RoleAssigned` |
| Created | `AssignRole` | Created | `RoleAssigned` |
| Created | `RevokeRole` | Created | `RoleRevoked` |

A user whose roles are all revoked still has a record. Revoking from that user is a role not
held, never a missing user.

## Actors

- **Bootstrap**, at first start: assigns the administrator role to the configured user so the
  system can be administered at all. In C# this is the only writer of roles.
- **Administrator**: nobody yet. The C# admin console reads roles and does not change them, and
  nothing calls revoke outside the tests. The commands exist so that when an administrator gets
  that screen, the change goes through the same audited path.

## Commands and events

Field names are the wire names.

| Command | Fields |
| --- | --- |
| `AssignRole` | `user_id`, `role` |
| `RevokeRole` | `user_id`, `role` |

| Event | Version | Fields |
| --- | --- | --- |
| `RoleAssigned` | 1 | `user_id`, `role` |
| `RoleRevoked` | 1 | `user_id`, `role` |

**Roles are stored as numbers**: 0 Customer, 1 Support, 2 Admin, 3 System. C# writes the role
without a string converter, so the number is the stored format. The numbering never changes; a
new role takes the next number, and a role is never renumbered or reused. Messages name the role
in words.

The events carry no timestamp. The time of a change is on the event's metadata.

## Invariants

| Id | Rule | Codes |
| --- | --- | --- |
| `ids_not_empty` | A role can be assigned only to a user id that is not the nil UUID. | `empty_id` |
| `role_held_once` | A user holds each role at most once. | `role_already_held` |
| `revoke_requires_role` | Only a role the user holds can be revoked. | `role_not_held` |
| `user_roles_must_exist` | A role can be revoked only from a user who has been assigned a role before. | `not_created` |

## Policies around this aggregate

None. Access reacts to no other context.

## Read models

The C# implementation projects the events into the current roles of each user, which the
authorization middleware reads. It does not exist in Rust yet.

## Hotspots, resolved

1. **Commands are new.** C# changes roles by calling the aggregate from the bootstrap service; it
   has no command records for them. `AssignRole` and `RevokeRole` are the Rust names, and they
   collapse C#'s create-or-assign into one command: the first assignment opens the record.
2. **An undefined role cannot be sent.** C# refuses a role outside the four with "Cannot assign an
   undefined role." In Rust the role is a closed type, so a request naming any other number fails
   to decode and never reaches the aggregate. That rule has no scenario: a specification can only
   hold commands that decode.
3. **Revoking from an unknown user** is `not_created`, the message every aggregate gives for a
   change before creation, matching C#.
4. **History is read as written.** Replaying an assignment of a role already held, or a
   revocation of a role not held, changes nothing and is not an error. Only new commands are
   checked.
