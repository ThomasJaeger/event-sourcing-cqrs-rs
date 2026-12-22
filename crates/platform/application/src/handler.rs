//! The generic command handler: load, decide, append, and for a keyed command the C# sequence
//! around it that makes a retry harmless.

use kernel::{
    Aggregate, AppendError, BoxError, Clock, CodecError, Command, CommandKey, DecisionContext,
    DomainError, EventCodec, EventMetadata, EventStore, IdempotencyStore, IdempotencyStoreError,
    NewEvent, ReadError, RecordedEvent, StreamId, UnexpectedEvent, whole_stream,
};
use uuid::Uuid;

use crate::context::CommandContext;
use crate::fingerprint::{FingerprintError, fingerprint};
use crate::rules::{NoRules, Refusal, Rules, Verdict};

/// What one handled command appended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Handled {
    pub stream: StreamId,
    /// The stream's version after the append. Equal to the loaded version when the decision
    /// recorded nothing.
    pub version: u32,
    pub event_ids: Vec<Uuid>,
}

/// How a command was answered.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// The aggregate decided now, and what it decided was appended.
    Decided(Handled),
    /// The command's key had already been carried out by an identical request. Nothing was
    /// decided again, and the caller sees the success it saw the first time.
    AlreadyCommitted,
}

const DIFFERENT_REQUEST: &str =
    "This key belongs to a different request. Use a new key for a new operation.";
const UNVERIFIED_REQUEST: &str =
    "The original request for this key cannot be verified. Reconcile its outcome before retrying.";

#[derive(Debug, thiserror::Error)]
pub enum HandleError<E: DomainError> {
    /// The aggregate refused the command. Nothing was appended.
    #[error(transparent)]
    Rejected(E),
    /// A rule above the aggregate refused the command. Nothing was appended.
    #[error(transparent)]
    Refused(Refusal),
    /// A rule above the aggregate could not be checked, or what it holds could not be taken or
    /// let go. Nothing about the command is known to have failed; sending it again is safe.
    #[error("a rule above the aggregate could not be checked")]
    Rules(#[source] BoxError),
    /// Another command appended to the stream between this one's load and its append. Nothing
    /// was appended; loading again and deciding again is safe.
    #[error("Concurrency conflict on stream {stream} at expected version {expected_version}.")]
    Concurrency {
        stream: StreamId,
        expected_version: u32,
    },
    /// The key is bound to a different request: another command, actor or authorization mode
    /// under the same key, or a first request whose fingerprint was never kept, which nothing can
    /// verify. Nothing was decided. The messages are C#'s.
    #[error("{}", if *unverified { UNVERIFIED_REQUEST } else { DIFFERENT_REQUEST })]
    IdempotencyConflict { unverified: bool },
    #[error("stream {stream} could not be read")]
    Read {
        stream: StreamId,
        #[source]
        source: ReadError,
    },
    #[error("stream {stream} holds an event at version {version} this build cannot read")]
    Undecodable {
        stream: StreamId,
        version: u32,
        #[source]
        source: CodecError,
    },
    #[error("stream {stream} is corrupt at version {version}")]
    CorruptStream {
        stream: StreamId,
        version: u32,
        #[source]
        source: UnexpectedEvent,
    },
    #[error("a decided event could not be encoded")]
    Encode(#[source] CodecError),
    /// A keyed command could not be written in its stored form, which its fingerprint is made
    /// from.
    #[error("the command could not be encoded for its fingerprint")]
    EncodeCommand(#[source] CodecError),
    #[error(transparent)]
    Fingerprint(FingerprintError),
    #[error(transparent)]
    Idempotency(IdempotencyStoreError),
    #[error("the event store refused or failed the append to stream {stream}")]
    Append {
        stream: StreamId,
        #[source]
        source: AppendError,
    },
}

/// The key a command runs under and the fingerprint of the request it is bound to.
struct Binding<'a> {
    key: &'a CommandKey,
    fingerprint: String,
}

#[derive(Debug)]
pub struct CommandHandler<S, C, I> {
    store: S,
    clock: C,
    idempotency: I,
}

impl<S: EventStore, C: Clock, I: IdempotencyStore> CommandHandler<S, C, I> {
    pub fn new(store: S, clock: C, idempotency: I) -> Self {
        Self {
            store,
            clock,
            idempotency,
        }
    }

    pub fn store(&self) -> &S {
        &self.store
    }

    /// The store keyed commands claim their keys in.
    pub fn idempotency(&self) -> &I {
        &self.idempotency
    }

    /// Loads the aggregate the command addresses, asks it to decide, and appends what it
    /// decided at the version it was loaded at.
    ///
    /// A keyed command first binds its key to the request's fingerprint and refuses a key bound
    /// to another request. A key already completed, or a receipt for it on the stream, answers
    /// [`Outcome::AlreadyCommitted`] without deciding again, as does a receipt that a racing
    /// attempt appended first. Every event the command records carries the key and the
    /// fingerprint, its receipt, and the key is recorded as completed once the append is done.
    /// This is the C# `IdempotencyBehavior` and `CommittedCommandGuard`, in their order.
    pub async fn handle<A: Aggregate>(
        &self,
        command: A::Command,
        context: &CommandContext,
    ) -> Result<Outcome, HandleError<A::Error>> {
        self.handle_with::<A, NoRules>(command, context, &NoRules)
            .await
    }

    /// [`CommandHandler::handle`] with rules above the aggregate, run where C# runs them: entered
    /// after the claim, consulted before the aggregate is read and before and after it decides,
    /// held through the append, and left before the completion is recorded.
    pub async fn handle_with<A: Aggregate, R: Rules<A>>(
        &self,
        command: A::Command,
        context: &CommandContext,
        rules: &R,
    ) -> Result<Outcome, HandleError<A::Error>> {
        let stream = StreamId::new(A::STREAM_PREFIX, context.tenant, command.aggregate_id());
        let Some(key) = &context.key else {
            return self
                .decide_within(&stream, &command, context, None, rules)
                .await;
        };

        let stored = command.encode().map_err(HandleError::EncodeCommand)?;
        let type_name = format!(
            "{}.{}",
            <A::Command as Command>::TYPE_NAMESPACE,
            command.command_type()
        );
        let fingerprint = fingerprint(context.actor_id, context.authorization, &type_name, &stored)
            .map_err(HandleError::Fingerprint)?;
        let claim = self
            .idempotency
            .claim(context.tenant, key, &fingerprint)
            .await
            .map_err(HandleError::Idempotency)?;
        ensure_match(claim.fingerprint.as_deref(), &fingerprint)?;
        if claim.completed {
            return Ok(Outcome::AlreadyCommitted);
        }

        let binding = Binding { key, fingerprint };
        let outcome = self
            .decide_within(&stream, &command, context, Some(&binding), rules)
            .await?;
        self.idempotency
            .record_completion(context.tenant, key, command.command_type())
            .await
            .map_err(HandleError::Idempotency)?;
        Ok(outcome)
    }

    // What the rules hold is let go whether the decision was appended or refused, and the
    // decision's own error wins over a failure to let go.
    async fn decide_within<A: Aggregate, R: Rules<A>>(
        &self,
        stream: &StreamId,
        command: &A::Command,
        context: &CommandContext,
        binding: Option<&Binding<'_>>,
        rules: &R,
    ) -> Result<Outcome, HandleError<A::Error>> {
        let held = rules.enter(command, context).await?;
        let decided = self.decide(stream, command, context, binding, rules).await;
        let left = rules.leave(held).await;
        let outcome = decided?;
        left?;
        Ok(outcome)
    }

    async fn decide<A: Aggregate, R: Rules<A>>(
        &self,
        stream: &StreamId,
        command: &A::Command,
        context: &CommandContext,
        binding: Option<&Binding<'_>>,
        rules: &R,
    ) -> Result<Outcome, HandleError<A::Error>> {
        rules.before_load(command, context).await?;
        let recorded = self.read::<A>(stream).await?;
        if let Some(binding) = binding
            && let Some(receipt) = receipt(&recorded, binding.key)
        {
            ensure_match(receipt.command_fingerprint.as_deref(), &binding.fingerprint)?;
            return Ok(Outcome::AlreadyCommitted);
        }
        let (state, version) = replay::<A>(stream, recorded)?;
        if rules.before_decide(&state, command, context).await? == Verdict::Quiet {
            return Ok(Outcome::Decided(Handled {
                stream: stream.clone(),
                version,
                event_ids: Vec::new(),
            }));
        }

        let decision = DecisionContext {
            now: self.clock.now(),
            source: context.source.clone(),
        };
        let events = state
            .decide(command, &decision)
            .map_err(HandleError::Rejected)?;
        rules.after_decide(&events, context).await?;
        let new_events = stamp::<A>(stream, version, &events, context, binding, &decision)?;

        match self.store.append(stream, version, &new_events).await {
            Ok(()) => Ok(Outcome::Decided(Handled {
                version: new_events
                    .last()
                    .map_or(version, |event| event.stream_version),
                event_ids: new_events.iter().map(|event| event.event_id).collect(),
                stream: stream.clone(),
            })),
            Err(AppendError::Concurrency {
                stream,
                expected_version,
            }) => {
                // The writer that won may be this command's own earlier attempt.
                if let Some(binding) = binding {
                    let recorded = self.read::<A>(&stream).await?;
                    if let Some(receipt) = receipt(&recorded, binding.key) {
                        ensure_match(receipt.command_fingerprint.as_deref(), &binding.fingerprint)?;
                        return Ok(Outcome::AlreadyCommitted);
                    }
                }
                Err(HandleError::Concurrency {
                    stream,
                    expected_version,
                })
            }
            Err(source) => Err(HandleError::Append {
                stream: stream.clone(),
                source,
            }),
        }
    }

    /// Replays a stream into the aggregate's state. Returns the state and the version it was
    /// rebuilt at, zero for a stream with no events.
    pub async fn load<A: Aggregate>(
        &self,
        stream: &StreamId,
    ) -> Result<(A, u32), HandleError<A::Error>> {
        let recorded = self.read::<A>(stream).await?;
        replay::<A>(stream, recorded)
    }

    async fn read<A: Aggregate>(
        &self,
        stream: &StreamId,
    ) -> Result<Vec<RecordedEvent>, HandleError<A::Error>> {
        self.store
            .read_stream(stream, 0)
            .await
            .and_then(|events| whole_stream(stream, events))
            .map_err(|source| HandleError::Read {
                stream: stream.clone(),
                source,
            })
    }
}

fn replay<A: Aggregate>(
    stream: &StreamId,
    recorded: Vec<RecordedEvent>,
) -> Result<(A, u32), HandleError<A::Error>> {
    let mut state = A::default();
    let mut version = 0;
    for stored in recorded {
        let event = A::Event::decode(&stored.event_type, stored.event_version, &stored.payload)
            .map_err(|source| HandleError::Undecodable {
                stream: stream.clone(),
                version: stored.stream_version,
                source,
            })?;
        state
            .evolve(&event)
            .map_err(|source| HandleError::CorruptStream {
                stream: stream.clone(),
                version: stored.stream_version,
                source,
            })?;
        version = stored.stream_version;
    }
    Ok((state, version))
}

// The first event a key's command recorded: its receipt.
fn receipt<'r>(recorded: &'r [RecordedEvent], key: &CommandKey) -> Option<&'r EventMetadata> {
    recorded
        .iter()
        .map(|event| &event.metadata)
        .find(|metadata| metadata.idempotency_key.as_deref() == Some(key.as_str()))
}

// C#'s IdempotencyConflictException.EnsureMatch: an ordinal comparison, and a binding with no
// fingerprint cannot be verified.
fn ensure_match<E: DomainError>(
    stored: Option<&str>,
    requested: &str,
) -> Result<(), HandleError<E>> {
    if stored == Some(requested) {
        return Ok(());
    }
    Err(HandleError::IdempotencyConflict {
        unverified: stored.is_none(),
    })
}

// The first event names the command as its cause; each later event names the one before it
// (Chapter 8), so a correlation trace reads as a chain rather than a fan. A keyed command's key
// and fingerprint ride on every event, as C# stamps them.
fn stamp<A: Aggregate>(
    stream: &StreamId,
    version: u32,
    events: &[A::Event],
    context: &CommandContext,
    binding: Option<&Binding<'_>>,
    decision: &DecisionContext,
) -> Result<Vec<NewEvent>, HandleError<A::Error>> {
    let mut stamped: Vec<NewEvent> = Vec::with_capacity(events.len());
    for (offset, event) in (1..).zip(events) {
        let event_id = Uuid::new_v4();
        let metadata = match stamped.last() {
            None => EventMetadata {
                event_id,
                correlation_id: context.correlation_id,
                causation_id: context.command_id,
                actor_id: context.actor_id,
                source: context.source.clone(),
                occurred_utc: decision.now,
                tenant: context.tenant,
                idempotency_key: binding.map(|binding| binding.key.as_str().to_owned()),
                command_fingerprint: binding.map(|binding| binding.fingerprint.clone()),
            },
            Some(previous) => previous.metadata.caused(event_id, decision.now),
        };
        stamped.push(NewEvent {
            stream_id: stream.clone(),
            stream_version: version.saturating_add(offset),
            event_id,
            event_type: event.event_type().to_owned(),
            event_version: event.event_version(),
            payload: event.encode().map_err(HandleError::Encode)?,
            metadata,
            occurred_utc: decision.now,
        });
    }
    Ok(stamped)
}
