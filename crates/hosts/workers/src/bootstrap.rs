//! The bootstrap administrator: the user the worker grants the Admin role when it starts, so the
//! system has someone who may assign roles before anyone has been assigned one (C# ADR 0028). The
//! grant is C#'s `BootstrapAdministratorService`, sent as the `AssignRole` command an operator's
//! tool sends, so the Access rules decide it and the relay delivers it like any other event.

use access::{AssignRole, Role, UserRolesCommand};
use application::{AuthorizationMode, CommandContext};
use commerce::{Adapters, Commerce, CommerceCommand, DispatchError};
use kernel::TenantId;
use uuid::Uuid;

/// The service the grant's event names as its source, as C#'s does.
const SOURCE: &str = "Workers";

/// How many times a grant is sent when another host's grant lands between its load and its
/// append. The second send finds the role held; the bound only stops a fault from looping.
const ATTEMPTS: u32 = 3;

/// What the grant found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Grant {
    /// The administrator now holds the Admin role.
    Granted,
    /// The administrator already held it, and nothing was appended.
    AlreadyHeld,
}

/// Grants `administrator` the Admin role unless they hold it already. No one acts for the grant,
/// so its event names the nil actor, as C#'s does; it carries an id of its own as its cause and
/// its correlation, where C# writes nil placeholders, so the grant can be told apart in a trace.
pub(crate) async fn grant_administrator<A: Adapters>(
    commerce: &Commerce<A>,
    administrator: Uuid,
) -> Result<Grant, DispatchError> {
    let command = CommerceCommand::UserRoles(UserRolesCommand::AssignRole(AssignRole {
        user_id: administrator,
        role: Role::Admin,
    }));
    let mut attempt = 1;
    loop {
        let context = CommandContext {
            command_id: Uuid::new_v4(),
            correlation_id: Uuid::new_v4(),
            actor_id: Uuid::nil(),
            source: SOURCE.to_owned(),
            tenant: TenantId::DEFAULT,
            authorization: AuthorizationMode::Unenforced,
            key: None,
        };
        match commerce.dispatch(command.clone(), &context).await {
            Ok(_) => return Ok(Grant::Granted),
            Err(DispatchError::Rejected {
                code: "role_already_held",
                ..
            }) => return Ok(Grant::AlreadyHeld),
            Err(DispatchError::Concurrency { .. }) if attempt < ATTEMPTS => attempt += 1,
            Err(error) => return Err(error),
        }
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]
pub(crate) mod testing {
    //! The commerce service in memory, and a store that loses races on purpose.

    use std::sync::atomic::{AtomicU32, Ordering};

    use commerce::InMemoryAdapters;
    use kernel::{
        AppendError, Clock, EventStore, NewEvent, ReadError, RecordedEvent, StreamId, StreamWindow,
        Timestamp,
    };

    use super::*;

    pub(crate) const ADMIN: Uuid = Uuid::from_u128(0x0a9f_7c2e_4d6b_4c1a_9f3e_2b8d_5e7a_1c40);

    #[derive(Clone, Copy, Debug)]
    pub(crate) struct FixedClock;

    impl Clock for FixedClock {
        fn now(&self) -> Timestamp {
            Timestamp::parse("2026-03-14T10:00:00Z").unwrap()
        }
    }

    pub(crate) fn commerce() -> Commerce<InMemoryAdapters<FixedClock>> {
        Commerce::new(InMemoryAdapters::new(FixedClock))
    }

    pub(crate) async fn assignments<A: Adapters>(commerce: &Commerce<A>) -> Vec<RecordedEvent> {
        commerce
            .adapters()
            .store()
            .read_all(0, 100)
            .await
            .unwrap()
            .into_iter()
            .filter(|event| event.event_type == "RoleAssigned")
            .collect()
    }

    type Memory = InMemoryAdapters<FixedClock>;

    /// The in-memory adapters, with a store that lets another writer's `RoleAssigned` land on
    /// the same stream just before each of its next `rivals` appends: the race two workers that
    /// start together run.
    pub(crate) struct Racing {
        memory: Memory,
        store: RacingStore,
    }

    pub(crate) struct RacingStore {
        inner: <Memory as Adapters>::Store,
        rivals: AtomicU32,
        rival_role: Role,
    }

    pub(crate) fn racing(rivals: u32, rival_role: Role) -> Commerce<Racing> {
        Commerce::new(Racing {
            memory: InMemoryAdapters::new(FixedClock),
            store: RacingStore {
                inner: Default::default(),
                rivals: AtomicU32::new(rivals),
                rival_role,
            },
        })
    }

    impl Adapters for Racing {
        type Store = RacingStore;
        type Clock = FixedClock;
        type Keys = <Memory as Adapters>::Keys;
        type Lock = <Memory as Adapters>::Lock;
        type Skus = <Memory as Adapters>::Skus;
        type Delays = <Memory as Adapters>::Delays;
        type ReadModels = <Memory as Adapters>::ReadModels;

        fn store(&self) -> &RacingStore {
            &self.store
        }

        fn clock(&self) -> &FixedClock {
            self.memory.clock()
        }

        fn keys(&self) -> &Self::Keys {
            self.memory.keys()
        }

        fn lock(&self) -> &Self::Lock {
            self.memory.lock()
        }

        fn skus(&self) -> &Self::Skus {
            self.memory.skus()
        }

        fn delays(&self) -> &Self::Delays {
            self.memory.delays()
        }

        fn read_models(&self) -> &Self::ReadModels {
            self.memory.read_models()
        }
    }

    impl EventStore for RacingStore {
        async fn append(
            &self,
            stream: &StreamId,
            expected_version: u32,
            events: &[NewEvent],
        ) -> Result<(), AppendError> {
            let racing = self
                .rivals
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                    left.checked_sub(1)
                })
                .is_ok();
            if racing {
                let mut rival = events[0].clone();
                rival.event_id = Uuid::new_v4();
                rival.metadata.event_id = rival.event_id;
                rival.payload = format!(
                    r#"{{"user_id":"{ADMIN}","role":{}}}"#,
                    self.rival_role as u8
                );
                self.inner
                    .append(stream, expected_version, &[rival])
                    .await?;
            }
            self.inner.append(stream, expected_version, events).await
        }

        async fn read_stream(
            &self,
            stream: &StreamId,
            after: u32,
        ) -> Result<Vec<RecordedEvent>, ReadError> {
            self.inner.read_stream(stream, after).await
        }

        async fn read_stream_window(
            &self,
            stream: &StreamId,
            max_count: u32,
        ) -> Result<StreamWindow, ReadError> {
            self.inner.read_stream_window(stream, max_count).await
        }

        async fn read_all(
            &self,
            after: i64,
            max_count: u32,
        ) -> Result<Vec<RecordedEvent>, ReadError> {
            self.inner.read_all(after, max_count).await
        }

        async fn append_process_manager_events(
            &self,
            stream: &StreamId,
            expected_version: u32,
            events: &[NewEvent],
        ) -> Result<(), AppendError> {
            self.inner
                .append_process_manager_events(stream, expected_version, events)
                .await
        }

        async fn read_process_manager_stream(
            &self,
            stream: &StreamId,
            after: u32,
        ) -> Result<Vec<RecordedEvent>, ReadError> {
            self.inner.read_process_manager_stream(stream, after).await
        }
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]
mod tests {
    use super::testing::{ADMIN, assignments, commerce, racing};
    use super::*;

    fn assign(role: Role) -> CommerceCommand {
        CommerceCommand::UserRoles(UserRolesCommand::AssignRole(AssignRole {
            user_id: ADMIN,
            role,
        }))
    }

    fn operator() -> CommandContext {
        CommandContext {
            command_id: Uuid::new_v4(),
            correlation_id: Uuid::new_v4(),
            actor_id: Uuid::new_v4(),
            source: "AdminConsole".to_owned(),
            tenant: TenantId::DEFAULT,
            authorization: AuthorizationMode::Unenforced,
            key: None,
        }
    }

    #[tokio::test]
    async fn a_user_with_no_roles_is_granted_admin_once() {
        let commerce = commerce();

        assert_eq!(
            grant_administrator(&commerce, ADMIN).await.unwrap(),
            Grant::Granted
        );
        assert_eq!(
            grant_administrator(&commerce, ADMIN).await.unwrap(),
            Grant::AlreadyHeld
        );

        let assigned = assignments(&commerce).await;
        assert_eq!(assigned.len(), 1, "{assigned:?}");
        let granted = &assigned[0];
        // A role is stored as its number, the way C# writes it: Admin is 2.
        assert_eq!(
            granted.payload,
            format!(r#"{{"user_id":"{ADMIN}","role":2}}"#)
        );
        assert_eq!(granted.metadata.actor_id, Uuid::nil());
        assert_eq!(granted.metadata.source, "Workers");
        assert_eq!(granted.metadata.tenant, TenantId::DEFAULT);
        assert!(!granted.metadata.correlation_id.is_nil());
        assert!(!granted.metadata.causation_id.is_nil());
        assert_eq!(granted.metadata.idempotency_key, None);
    }

    #[tokio::test]
    async fn a_user_who_holds_other_roles_is_granted_admin_beside_them() {
        let commerce = commerce();
        commerce
            .dispatch(assign(Role::Support), &operator())
            .await
            .unwrap();

        assert_eq!(
            grant_administrator(&commerce, ADMIN).await.unwrap(),
            Grant::Granted
        );

        let roles: Vec<String> = assignments(&commerce)
            .await
            .into_iter()
            .map(|event| event.payload)
            .collect();
        // Support is stored as 1 and Admin as 2.
        assert_eq!(
            roles,
            [
                format!(r#"{{"user_id":"{ADMIN}","role":1}}"#),
                format!(r#"{{"user_id":"{ADMIN}","role":2}}"#),
            ]
        );
    }

    #[tokio::test]
    async fn a_user_who_already_holds_admin_is_left_as_they_are() {
        let commerce = commerce();
        commerce
            .dispatch(assign(Role::Admin), &operator())
            .await
            .unwrap();

        assert_eq!(
            grant_administrator(&commerce, ADMIN).await.unwrap(),
            Grant::AlreadyHeld
        );
        assert_eq!(assignments(&commerce).await.len(), 1);
    }

    #[tokio::test]
    async fn a_grant_that_loses_a_race_to_another_workers_grant_finds_the_role_held() {
        let commerce = racing(1, Role::Admin);

        assert_eq!(
            grant_administrator(&commerce, ADMIN).await.unwrap(),
            Grant::AlreadyHeld
        );
        // Only the other worker's grant is in the log.
        assert_eq!(assignments(&commerce).await.len(), 1);
    }

    #[tokio::test]
    async fn a_grant_that_loses_a_race_to_another_role_is_sent_again_and_lands() {
        let commerce = racing(1, Role::Support);

        assert_eq!(
            grant_administrator(&commerce, ADMIN).await.unwrap(),
            Grant::Granted
        );
        let roles: Vec<String> = assignments(&commerce)
            .await
            .into_iter()
            .map(|event| event.payload)
            .collect();
        assert_eq!(
            roles,
            [
                format!(r#"{{"user_id":"{ADMIN}","role":1}}"#),
                format!(r#"{{"user_id":"{ADMIN}","role":2}}"#),
            ]
        );
    }

    #[tokio::test]
    async fn a_grant_that_loses_every_race_gives_up_after_three_sends() {
        // Only a fault lands a write ahead of every send; the grant stops rather than loop.
        let commerce = racing(u32::MAX, Role::Support);

        let refused = grant_administrator(&commerce, ADMIN).await.unwrap_err();

        assert!(
            matches!(refused, DispatchError::Concurrency { .. }),
            "{refused:?}"
        );
        assert_eq!(assignments(&commerce).await.len(), 3);
    }
}
