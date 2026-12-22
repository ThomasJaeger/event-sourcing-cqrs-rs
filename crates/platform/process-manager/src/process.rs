//! The process manager contract, and one instance of a process as its stream holds it. Pattern
//! from Chapter 10.

use std::fmt;
use std::future::Future;

use kernel::{
    Aggregate, CodecError, EventCodec, StreamId, StreamPrefix, TenantId, Timestamp, UnexpectedEvent,
};
use serde::Serialize;
use serde::de::DeserializeOwned;
use uuid::Uuid;

use crate::port::WorkflowPort;

/// The identity a process manager acts under. Its id is the actor on every event it writes and
/// every command it sends; its service name is the `source` in their metadata.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SystemActor {
    pub id: Uuid,
    pub service_name: &'static str,
}

/// The message a reaction answers. Everything the process manager writes while reacting names it
/// as the cause, so a correlation trace runs from the customer's command through every step.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Cause {
    /// The delivered event's id. For a timeout, the id of the event that scheduled it, which the
    /// delay queue stores beside the command.
    pub event_id: Uuid,
    pub correlation_id: Uuid,
    pub tenant: TenantId,
    /// When the delivered event occurred. For a timeout, when the delay queue delivered it.
    pub occurred_utc: Timestamp,
}

/// What one process manager reacts to: events from the aggregates it coordinates, and the
/// timeouts it scheduled for itself. One closed enum per process manager.
pub trait Message: Sized + Send + Sync + fmt::Debug {
    /// The storage names of the events it reacts to.
    const EVENT_TYPES: &'static [&'static str];

    /// The command types of the timeouts it schedules and then reacts to when they fall due.
    const TIMEOUT_TYPES: &'static [&'static str];

    /// The schema version an event it reacts to is written at today, or `None` when it does not
    /// react to that event.
    fn current_version(event_type: &str) -> Option<u16>;

    /// Reads a delivered event through the codec of the aggregate that recorded it, so an older
    /// stored shape arrives upcast.
    fn from_event(event_type: &str, version: u16, payload: &str) -> Result<Self, CodecError>;

    /// Reads a timeout in the stored form it was scheduled in.
    fn from_timeout(command_type: &str, payload: &str) -> Result<Self, CodecError>;

    /// The event's storage name, or the timeout's command type.
    fn message_type(&self) -> &'static str;
}

/// A command a process manager schedules for itself through the delay queue, such as "if the
/// payment has not been authorized by then, give up". Its stored form is the snake_case JSON C#
/// writes into the same queue.
pub trait Timeout: Serialize + DeserializeOwned + Send + Sync {
    const COMMAND_TYPE: &'static str;

    /// The namespace of the C# command record it mirrors. With the command type it makes the
    /// .NET type name the delay queue's claim fingerprints (ADR 0008).
    const TYPE_NAMESPACE: &'static str;
}

/// A policy from the event storming wall, run as an event-sourced workflow.
///
/// The state is the process manager's own: what it has asked for, what came back, and why it
/// gave up, if it did. It changes only through `evolve`, from events on the process manager's own
/// stream, and never holds another aggregate's state.
///
/// `react` answers one message. It loads its process through the port, reads the history of the
/// aggregates it coordinates, records its own events, sends commands with idempotency keys and
/// schedules timeouts, all through the same port (ADR 0006). Every effect is ordered: a step that
/// mints an id saves it before sending the command that carries it, so a redelivery after a crash
/// sends the same command again rather than a second one.
pub trait ProcessManager: Default + Send + Sync + 'static {
    /// The process manager's name in the ubiquitous language, such as `OrderFulfillment`.
    const NAME: &'static str;

    /// The leading segment of its stream ids, in the `pm-` family.
    const STREAM_PREFIX: StreamPrefix;

    /// The actor it writes and sends as.
    const ACTOR: SystemActor;

    /// Every command type its reactions send. A specification run checks each is sent at least
    /// once.
    const SENDS: &'static [&'static str];

    type Event: EventCodec + Clone + PartialEq + fmt::Debug + Send + Sync;
    type Message: Message;
    type Error: std::error::Error + Send + Sync + 'static;

    /// Applies one of its own events. Like an aggregate's, it never re-checks a rule; it refuses
    /// only an event that makes the state meaningless.
    fn evolve(&mut self, event: &Self::Event) -> Result<(), UnexpectedEvent>;

    /// Answers one delivered event or timeout. An error leaves every effect before it in place
    /// and asks for the message to be delivered again.
    fn react<W: WorkflowPort>(
        message: &Self::Message,
        cause: &Cause,
        port: &mut W,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;
}

/// One process manager instance: its stream, the state its stored events build, and what it has
/// recorded since they were read.
#[derive(Debug)]
pub struct Process<P: ProcessManager> {
    stream: StreamId,
    state: P,
    version: u32,
    pending: Vec<P::Event>,
}

/// A stored event an `evolve` refuses, a process manager's own or an aggregate's. The stream is
/// corrupt or was written by a defective writer, so loading stops rather than guess at the state.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("stream {stream} cannot replay its event at version {version}")]
pub struct ReplayError {
    pub stream: StreamId,
    pub version: u32,
    #[source]
    pub source: UnexpectedEvent,
}

/// One aggregate's history, oldest first, as the aggregate's own `evolve` accepted it. Only
/// [`History::replay`] makes one, so every history a [`WorkflowPort`] hands a reaction has been
/// replayed the way loading the aggregate for a command would replay it, and no fold repeats the
/// aggregate's refusals. A reaction reads the events, never the state the replay built.
pub struct History<A: Aggregate> {
    events: Vec<A::Event>,
}

impl<A: Aggregate> History<A> {
    /// Replays the stored events through a fresh aggregate's `evolve`. An empty history is an
    /// aggregate that does not exist.
    pub fn replay(stream: &StreamId, events: Vec<A::Event>) -> Result<Self, ReplayError> {
        let mut aggregate = A::default();
        let mut version: u32 = 0;
        for event in &events {
            version = version.saturating_add(1);
            aggregate.evolve(event).map_err(|source| ReplayError {
                stream: stream.clone(),
                version,
                source,
            })?;
        }
        Ok(Self { events })
    }

    pub fn is_empty(&self) -> bool {
        self.events.is_empty()
    }
}

impl<A: Aggregate> IntoIterator for History<A> {
    type Item = A::Event;
    type IntoIter = std::vec::IntoIter<A::Event>;

    fn into_iter(self) -> Self::IntoIter {
        self.events.into_iter()
    }
}

impl<A: Aggregate> fmt::Debug for History<A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("History")
            .field("aggregate", &A::NAME)
            .field("events", &self.events)
            .finish()
    }
}

impl<P: ProcessManager> Process<P> {
    /// A process whose stream holds nothing yet: the default state at version zero.
    pub fn new(stream: StreamId) -> Self {
        Self {
            stream,
            state: P::default(),
            version: 0,
            pending: Vec::new(),
        }
    }

    /// Rebuilds a process from its stored events, oldest first. A stream's versions run from one
    /// without gaps, so the count of events is the version reached.
    pub fn replay(
        stream: StreamId,
        history: impl IntoIterator<Item = P::Event>,
    ) -> Result<Self, ReplayError> {
        let mut process = Self::new(stream);
        for event in history {
            let version = process.version.saturating_add(1);
            process.state.evolve(&event).map_err(|source| ReplayError {
                stream: process.stream.clone(),
                version,
                source,
            })?;
            process.version = version;
        }
        Ok(process)
    }

    /// Applies a new event and holds it for the next save. An event `evolve` refuses is neither
    /// applied nor held.
    pub fn record(&mut self, event: P::Event) -> Result<(), UnexpectedEvent> {
        self.state.evolve(&event)?;
        self.pending.push(event);
        Ok(())
    }

    pub fn stream(&self) -> &StreamId {
        &self.stream
    }

    pub fn state(&self) -> &P {
        &self.state
    }

    /// The version the stored events reach. Events recorded since are not counted until saved.
    pub fn version(&self) -> u32 {
        self.version
    }

    /// True once the stream holds at least one event.
    pub fn exists(&self) -> bool {
        self.version > 0
    }

    /// What was recorded since the process was loaded or last saved, oldest first.
    pub fn pending(&self) -> &[P::Event] {
        &self.pending
    }

    /// For a port's `save`, once the pending events are appended after [`Process::version`].
    pub fn mark_stored(&mut self) {
        let count = u32::try_from(self.pending.len()).unwrap_or(u32::MAX);
        self.version = self.version.saturating_add(count);
        self.pending.clear();
    }
}
