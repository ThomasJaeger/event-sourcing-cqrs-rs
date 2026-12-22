//! The aggregate contract. Patterns from Chapters 7 and 9, shaped as decide and evolve (ADR 0002).

use std::fmt;

use uuid::Uuid;

use crate::codec::{CodecError, CommandBody, EventCodec};
use crate::ids::StreamPrefix;
use crate::time::Timestamp;

/// A rule violation an aggregate reports instead of recording events.
pub trait DomainError: std::error::Error + Send + Sync + 'static {
    /// A stable, machine-readable name for the violated rule, such as `not_draft`. Scenarios and
    /// API responses match on the code; the human message is free to change.
    fn code(&self) -> &'static str;
}

/// A request to change one aggregate. Commands are named in the imperative and carry business
/// intent, never a bag of fields to overwrite.
pub trait Command: Sized + Send + Sync + PartialEq + fmt::Debug {
    /// Every wire name [`Command::decode`] accepts, one per command. A specification run checks
    /// that each has at least one scenario where it succeeds.
    const COMMAND_TYPES: &'static [&'static str];

    /// The namespace of the C# command records these commands mirror, such as
    /// `EventSourcingCqrs.Application.Commands.Sales`. With the wire name it makes the .NET type
    /// name a keyed command's fingerprint hashes (ADR 0008).
    const TYPE_NAMESPACE: &'static str;

    /// The command's wire name, such as `PlaceOrder`.
    fn command_type(&self) -> &'static str;

    /// The aggregate instance this command addresses.
    fn aggregate_id(&self) -> Uuid;

    /// Reads a command body by wire name. Hosts dispatch by name through this; so do scenarios.
    /// The body is the stored form's text or a host's request form of it (ADR 0010).
    fn decode(command_type: &str, payload: impl CommandBody) -> Result<Self, CodecError>;

    /// The command's stored form: the snake_case JSON C# writes when it keeps a command, as its
    /// delay queue does. [`Command::decode`] reads it back under [`Command::command_type`].
    fn encode(&self) -> Result<String, CodecError>;
}

/// What a decision may know about the moment it runs, beyond the command and the state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecisionContext {
    /// The instant every event this decision records is stamped with.
    pub now: Timestamp,
    /// The service the command entered through, such as `Api`.
    pub source: String,
}

/// A stored event that cannot follow the state replayed before it, such as a second creation
/// event or a change to an aggregate that was never created. The stream is corrupt or was written
/// by a defective writer, so loading stops here instead of guessing at the state.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{aggregate} cannot apply {event_type}: {reason}")]
pub struct UnexpectedEvent {
    pub aggregate: &'static str,
    pub event_type: &'static str,
    pub reason: &'static str,
}

/// An event-sourced aggregate as two pure functions over its own state.
///
/// `decide` enforces invariants and answers with new events or a rule violation; it never
/// mutates. `evolve` is the only way state changes, and it runs for events just decided and for
/// events replayed from the store alike. Neither function performs I/O, so the whole aggregate is
/// testable with values alone. The default value is the state before the first event.
///
/// `evolve` never re-checks business rules. Events are facts, and history written under an older
/// rule must still replay (Chapter 11). It refuses only what makes the state itself meaningless,
/// and reports that as [`UnexpectedEvent`].
pub trait Aggregate: Default + Send + Sync + 'static {
    /// The aggregate's name in the ubiquitous language, such as `Order`.
    const NAME: &'static str;

    /// The leading segment of this aggregate's stream ids.
    const STREAM_PREFIX: StreamPrefix;

    type Command: Command;
    type Event: EventCodec + Clone + PartialEq + fmt::Debug + Send + Sync;
    type Error: DomainError;

    fn decide(
        &self,
        command: &Self::Command,
        context: &DecisionContext,
    ) -> Result<Vec<Self::Event>, Self::Error>;

    fn evolve(&mut self, event: &Self::Event) -> Result<(), UnexpectedEvent>;
}
