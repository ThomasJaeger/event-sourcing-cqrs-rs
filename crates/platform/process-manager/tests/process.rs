//! A process manager's own stream: recording, replaying, and saving through the repository with
//! the metadata C# stamps. The workflow here is a toy with two events, enough to exercise the
//! contract without any domain.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use event_store_memory::InMemoryEventStore;
use kernel::codec::{decode_payload, encode_payload};
use kernel::{
    Clock, CodecError, EventCodec, EventMetadata, EventPayload, EventStore, NewEvent, StreamId,
    StreamPrefix, TenantId, Timestamp, UnexpectedEvent,
};
use process_manager::{
    Cause, Message, PortError, Process, ProcessManager, ProcessManagerRepository, RepositoryError,
    SystemActor, WorkflowPort,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

const REMINDER: StreamPrefix = StreamPrefix::process_manager("pm-reminder");

#[derive(Debug, Default)]
enum Reminder {
    #[default]
    New,
    Waiting {
        note_id: Uuid,
    },
    Sent,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct ReminderSet {
    note_id: Uuid,
}

impl EventPayload for ReminderSet {
    const EVENT_TYPE: &'static str = "ReminderSet";
    const VERSION: u16 = 1;
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct ReminderSent {}

impl EventPayload for ReminderSent {
    const EVENT_TYPE: &'static str = "ReminderSent";
    const VERSION: u16 = 1;
}

#[derive(Clone, Debug, PartialEq)]
enum ReminderEvent {
    Set(ReminderSet),
    Sent(ReminderSent),
}

impl EventCodec for ReminderEvent {
    const EVENT_TYPES: &'static [&'static str] =
        &[ReminderSet::EVENT_TYPE, ReminderSent::EVENT_TYPE];

    fn event_type(&self) -> &'static str {
        match self {
            Self::Set(_) => ReminderSet::EVENT_TYPE,
            Self::Sent(_) => ReminderSent::EVENT_TYPE,
        }
    }

    fn event_version(&self) -> u16 {
        1
    }

    fn encode(&self) -> Result<String, CodecError> {
        match self {
            Self::Set(payload) => encode_payload(payload),
            Self::Sent(payload) => encode_payload(payload),
        }
    }

    fn decode(event_type: &str, version: u16, payload: &str) -> Result<Self, CodecError> {
        match (event_type, version) {
            ("ReminderSet", 1) => decode_payload(event_type, version, payload).map(Self::Set),
            ("ReminderSent", 1) => decode_payload(event_type, version, payload).map(Self::Sent),
            _ => Err(CodecError::UnknownEventType {
                event_type: event_type.to_owned(),
            }),
        }
    }

    fn current_version(event_type: &str) -> Option<u16> {
        Self::EVENT_TYPES.contains(&event_type).then_some(1)
    }
}

/// The toy reacts to nothing; these tests cover its stream, not its reactions.
#[derive(Debug)]
enum Nothing {}

impl Message for Nothing {
    const EVENT_TYPES: &'static [&'static str] = &[];
    const TIMEOUT_TYPES: &'static [&'static str] = &[];

    fn current_version(_event_type: &str) -> Option<u16> {
        None
    }

    fn from_event(event_type: &str, _version: u16, _payload: &str) -> Result<Self, CodecError> {
        Err(CodecError::UnknownEventType {
            event_type: event_type.to_owned(),
        })
    }

    fn from_timeout(command_type: &str, _payload: &str) -> Result<Self, CodecError> {
        Err(CodecError::UnknownCommandType {
            command_type: command_type.to_owned(),
        })
    }

    fn message_type(&self) -> &'static str {
        match *self {}
    }
}

impl ProcessManager for Reminder {
    const NAME: &'static str = "Reminder";
    const STREAM_PREFIX: StreamPrefix = REMINDER;
    const ACTOR: SystemActor = SystemActor {
        id: Uuid::from_u128(0x5eed_0000_0000_4000_8000_0000_0000_0001),
        service_name: "pm:reminder",
    };
    const SENDS: &'static [&'static str] = &[];

    type Event = ReminderEvent;
    type Message = Nothing;
    type Error = PortError;

    fn evolve(&mut self, event: &ReminderEvent) -> Result<(), UnexpectedEvent> {
        let refuse = |event_type, reason| UnexpectedEvent {
            aggregate: Self::NAME,
            event_type,
            reason,
        };
        match (&*self, event) {
            (Self::New, ReminderEvent::Set(set)) => {
                *self = Self::Waiting {
                    note_id: set.note_id,
                };
                Ok(())
            }
            (Self::Waiting { .. }, ReminderEvent::Sent(_)) => {
                *self = Self::Sent;
                Ok(())
            }
            (_, ReminderEvent::Set(_)) => Err(refuse("ReminderSet", "the reminder is already set")),
            (_, ReminderEvent::Sent(_)) => Err(refuse("ReminderSent", "nothing is waiting")),
        }
    }

    async fn react<W: WorkflowPort>(
        message: &Nothing,
        _cause: &Cause,
        _port: &mut W,
    ) -> Result<(), PortError> {
        match *message {}
    }
}

#[derive(Debug)]
struct FixedClock(Timestamp);

impl Clock for FixedClock {
    fn now(&self) -> Timestamp {
        self.0
    }
}

fn at(text: &str) -> Timestamp {
    Timestamp::parse(text).unwrap()
}

fn note_id() -> Uuid {
    Uuid::parse_str("6f2b1c1e-4b8a-4d6e-9a51-0c3f7d2e8a10").unwrap()
}

fn set() -> ReminderEvent {
    ReminderEvent::Set(ReminderSet { note_id: note_id() })
}

fn sent() -> ReminderEvent {
    ReminderEvent::Sent(ReminderSent {})
}

fn stream() -> StreamId {
    StreamId::new(REMINDER, TenantId::DEFAULT, note_id())
}

fn cause() -> Cause {
    Cause {
        event_id: Uuid::from_u128(0xca05e),
        correlation_id: Uuid::from_u128(0xc0441),
        tenant: TenantId::DEFAULT,
        occurred_utc: at("2026-03-14T09:00:00Z"),
    }
}

type Repository = ProcessManagerRepository<InMemoryEventStore, FixedClock>;

fn repository() -> Repository {
    ProcessManagerRepository::new(
        InMemoryEventStore::default(),
        FixedClock(at("2026-03-14T09:00:01.123456Z")),
    )
}

// --- The process in memory ---------------------------------------------------------------------

#[test]
fn a_new_process_starts_from_the_default_state_at_version_zero() {
    let process = Process::<Reminder>::new(stream());
    assert!(matches!(process.state(), Reminder::New));
    assert_eq!(process.version(), 0);
    assert!(!process.exists());
    assert!(process.pending().is_empty());
    assert_eq!(process.stream(), &stream());
}

#[test]
fn recording_applies_the_event_and_holds_it_until_it_is_stored() {
    let mut process = Process::<Reminder>::new(stream());
    process.record(set()).unwrap();
    assert!(matches!(process.state(), Reminder::Waiting { .. }));
    assert_eq!(process.pending(), &[set()]);
    assert_eq!(process.version(), 0, "pending events are not stored yet");
    assert!(!process.exists());
}

#[test]
fn an_event_evolve_refuses_is_neither_applied_nor_kept() {
    let mut process = Process::<Reminder>::new(stream());
    let refused = process.record(sent()).unwrap_err();
    assert_eq!(refused.event_type, "ReminderSent");
    assert!(matches!(process.state(), Reminder::New));
    assert!(process.pending().is_empty());
}

#[test]
fn replay_counts_stream_versions_from_one() {
    let process = Process::<Reminder>::replay(stream(), vec![set(), sent()]).unwrap();
    assert!(matches!(process.state(), Reminder::Sent));
    assert_eq!(process.version(), 2);
    assert!(process.exists());
    assert!(process.pending().is_empty());
}

#[test]
fn replay_names_the_version_evolve_refused() {
    let error = Process::<Reminder>::replay(stream(), vec![set(), set()]).unwrap_err();
    assert_eq!(error.stream, stream());
    assert_eq!(error.version, 2);
}

#[test]
fn marking_the_pending_events_stored_moves_the_version_past_them() {
    let mut process = Process::<Reminder>::new(stream());
    process.record(set()).unwrap();
    process.record(sent()).unwrap();
    process.mark_stored();
    assert_eq!(process.version(), 2);
    assert!(process.exists());
    assert!(process.pending().is_empty());
}

// --- The repository over a real store ----------------------------------------------------------

#[tokio::test]
async fn a_saved_process_loads_back_with_its_state_and_version() {
    let repository = repository();
    let mut process = repository
        .load::<Reminder>(TenantId::DEFAULT, note_id())
        .await
        .unwrap();
    assert!(!process.exists());
    process.record(set()).unwrap();
    repository.save(&mut process, &cause()).await.unwrap();
    assert_eq!(process.version(), 1);
    assert!(process.pending().is_empty());

    let loaded = repository
        .load::<Reminder>(TenantId::DEFAULT, note_id())
        .await
        .unwrap();
    assert_eq!(loaded.version(), 1);
    assert!(matches!(loaded.state(), Reminder::Waiting { note_id: id } if *id == note_id()));
}

#[tokio::test]
async fn the_first_saved_event_names_the_cause_and_each_later_one_the_event_before_it() {
    let repository = repository();
    let store = repository.store();
    let mut process = repository
        .load::<Reminder>(TenantId::DEFAULT, note_id())
        .await
        .unwrap();
    process.record(set()).unwrap();
    process.record(sent()).unwrap();
    repository.save(&mut process, &cause()).await.unwrap();

    let stored = store
        .read_process_manager_stream(&stream(), 0)
        .await
        .unwrap();
    let [first, second] = stored.as_slice() else {
        panic!("expected two stored events, found {}", stored.len());
    };
    let expected = EventMetadata {
        event_id: first.event_id,
        correlation_id: cause().correlation_id,
        causation_id: cause().event_id,
        actor_id: Reminder::ACTOR.id,
        source: "pm:reminder".to_owned(),
        occurred_utc: at("2026-03-14T09:00:01.123456Z"),
        tenant: TenantId::DEFAULT,
        idempotency_key: None,
        command_fingerprint: None,
    };
    assert_eq!(first.metadata, expected);
    assert_eq!(first.occurred_utc, expected.occurred_utc);
    assert_eq!(second.metadata.causation_id, first.event_id);
    assert_eq!(second.metadata.correlation_id, cause().correlation_id);
    assert_eq!(second.metadata.actor_id, Reminder::ACTOR.id);
    assert_ne!(second.event_id, first.event_id);
    assert_eq!(
        (first.event_type.as_str(), first.stream_version),
        ("ReminderSet", 1)
    );
    assert_eq!(
        (second.event_type.as_str(), second.stream_version),
        ("ReminderSent", 2)
    );
    assert_eq!(first.payload, set().encode().unwrap());
}

#[tokio::test]
async fn a_second_save_starts_its_chain_from_the_cause_again() {
    let repository = repository();
    let store = repository.store();
    let mut process = Process::<Reminder>::new(stream());
    process.record(set()).unwrap();
    repository.save(&mut process, &cause()).await.unwrap();

    let later = Cause {
        event_id: Uuid::from_u128(0xca05e2),
        ..cause()
    };
    process.record(sent()).unwrap();
    repository.save(&mut process, &later).await.unwrap();
    assert_eq!(process.version(), 2);

    let stored = store
        .read_process_manager_stream(&stream(), 1)
        .await
        .unwrap();
    assert_eq!(stored.len(), 1);
    assert_eq!(stored[0].stream_version, 2);
    assert_eq!(stored[0].metadata.causation_id, later.event_id);
}

#[tokio::test]
async fn saving_with_nothing_pending_appends_nothing() {
    let repository = repository();
    let store = repository.store();
    let mut process = Process::<Reminder>::new(stream());
    repository.save(&mut process, &cause()).await.unwrap();
    assert_eq!(process.version(), 0);
    assert!(
        store
            .read_process_manager_stream(&stream(), 0)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn a_stale_save_is_a_concurrency_conflict_that_keeps_its_events_pending() {
    let repository = repository();
    let store = repository.store();
    let mut first = Process::<Reminder>::new(stream());
    let mut second = Process::<Reminder>::new(stream());
    first.record(set()).unwrap();
    second.record(set()).unwrap();
    repository.save(&mut first, &cause()).await.unwrap();

    let error = repository.save(&mut second, &cause()).await.unwrap_err();
    assert!(matches!(
        error,
        RepositoryError::Concurrency {
            expected_version: 0,
            ..
        }
    ));
    assert_eq!(
        error.to_string(),
        "Concurrency conflict on stream pm-reminder:6f2b1c1e4b8a4d6e9a510c3f7d2e8a10 at expected version 0."
    );
    assert_eq!(second.version(), 0);
    assert_eq!(second.pending(), &[set()]);
    assert_eq!(
        store
            .read_process_manager_stream(&stream(), 0)
            .await
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn a_process_managers_events_stay_out_of_the_global_read() {
    let repository = repository();
    let store = repository.store();
    let mut process = Process::<Reminder>::new(stream());
    process.record(set()).unwrap();
    repository.save(&mut process, &cause()).await.unwrap();
    assert!(store.read_all(0, 100).await.unwrap().is_empty());
}

#[tokio::test]
async fn a_process_for_another_tenant_lives_on_that_tenants_stream() {
    let tenant =
        TenantId::new(Uuid::parse_str("3c9e5a71-0d2f-4b86-9e13-a7c4f2d8b650").unwrap()).unwrap();
    let repository = repository();
    let store = repository.store();
    let mut process = repository
        .load::<Reminder>(tenant, note_id())
        .await
        .unwrap();
    assert_eq!(
        process.stream().as_str(),
        "pm-reminder:3c9e5a710d2f4b869e13a7c4f2d8b650:6f2b1c1e4b8a4d6e9a510c3f7d2e8a10"
    );
    process.record(set()).unwrap();
    repository
        .save(&mut process, &Cause { tenant, ..cause() })
        .await
        .unwrap();
    let stored = store
        .read_process_manager_stream(process.stream(), 0)
        .await
        .unwrap();
    assert_eq!(stored[0].metadata.tenant, tenant);
}

#[tokio::test]
async fn a_stored_event_this_build_cannot_read_names_its_version() {
    let repository = repository();
    let store = repository.store();
    append_raw(store, 1, "ReminderSet", &set().encode().unwrap()).await;
    append_raw(store, 2, "ReminderSnoozed", "{}").await;

    let error = repository
        .load::<Reminder>(TenantId::DEFAULT, note_id())
        .await
        .unwrap_err();
    assert!(
        matches!(error, RepositoryError::Undecodable { version: 2, .. }),
        "{error:?}"
    );
}

#[tokio::test]
async fn a_stored_event_the_process_cannot_replay_names_its_version() {
    let repository = repository();
    let store = repository.store();
    append_raw(store, 1, "ReminderSet", &set().encode().unwrap()).await;
    append_raw(store, 2, "ReminderSet", &set().encode().unwrap()).await;

    let error = repository
        .load::<Reminder>(TenantId::DEFAULT, note_id())
        .await
        .unwrap_err();
    assert!(
        matches!(error, RepositoryError::Corrupt { version: 2, .. }),
        "{error:?}"
    );
}

async fn append_raw(store: &InMemoryEventStore, version: u32, event_type: &str, payload: &str) {
    let event_id = Uuid::new_v4();
    let occurred_utc = at("2026-03-14T08:00:00Z");
    let event = NewEvent {
        stream_id: stream(),
        stream_version: version,
        event_id,
        event_type: event_type.to_owned(),
        event_version: 1,
        payload: payload.to_owned(),
        metadata: EventMetadata {
            event_id,
            correlation_id: Uuid::from_u128(1),
            causation_id: Uuid::from_u128(2),
            actor_id: Reminder::ACTOR.id,
            source: "pm:reminder".to_owned(),
            occurred_utc,
            tenant: TenantId::DEFAULT,
            idempotency_key: None,
            command_fingerprint: None,
        },
        occurred_utc,
    };
    store
        .append_process_manager_events(&stream(), version - 1, &[event])
        .await
        .unwrap();
}
