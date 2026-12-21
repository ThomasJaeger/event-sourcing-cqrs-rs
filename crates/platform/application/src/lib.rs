//! Command handling. Pattern from Chapter 8: load the aggregate from its stream, decide, append
//! with optimistic concurrency on the version that was loaded.
//!
//! One generic handler serves every aggregate, as `EventStoreRepository<TAggregate>` does in the
//! C# reference: loading by replay is identical across aggregates, and every event store sits
//! behind one port.
//!
//! Not in this slice, and so not pretended: idempotency-key enforcement and command receipts,
//! authorization, and the logging and validation middleware. The handler writes neither an
//! idempotency key nor a command fingerprint into metadata until enforcement exists to honor them.

use kernel::{
    Aggregate, AppendError, Clock, CodecError, Command, DecisionContext, DomainError, EventCodec,
    EventMetadata, EventStore, NewEvent, ReadError, StreamId, TenantId, UnexpectedEvent,
};
use uuid::Uuid;

/// Who is asking, on whose behalf, and as part of which conversation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommandContext {
    /// This command's own id. The first event it records names it as its cause.
    pub command_id: Uuid,
    /// The id every message in one business conversation shares.
    pub correlation_id: Uuid,
    pub actor_id: Uuid,
    /// The service the command entered through, such as `Api`.
    pub source: String,
    pub tenant: TenantId,
}

/// What one handled command appended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Handled {
    pub stream: StreamId,
    /// The stream's version after the append. Equal to the loaded version when the decision
    /// recorded nothing.
    pub version: u32,
    pub event_ids: Vec<Uuid>,
}

#[derive(Debug, thiserror::Error)]
pub enum HandleError<E: DomainError> {
    /// The aggregate refused the command. Nothing was appended.
    #[error(transparent)]
    Rejected(E),
    /// Another command appended to the stream between this one's load and its append. Nothing
    /// was appended; loading again and deciding again is safe.
    #[error("Concurrency conflict on stream {stream} at expected version {expected_version}.")]
    Concurrency {
        stream: StreamId,
        expected_version: u32,
    },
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
    #[error("the event store refused or failed the append to stream {stream}")]
    Append {
        stream: StreamId,
        #[source]
        source: AppendError,
    },
}

#[derive(Debug)]
pub struct CommandHandler<S, C> {
    store: S,
    clock: C,
}

impl<S: EventStore, C: Clock> CommandHandler<S, C> {
    pub fn new(store: S, clock: C) -> Self {
        Self { store, clock }
    }

    pub fn store(&self) -> &S {
        &self.store
    }

    /// Loads the aggregate the command addresses, asks it to decide, and appends what it
    /// decided at the version it was loaded at.
    pub async fn handle<A: Aggregate>(
        &self,
        command: A::Command,
        context: &CommandContext,
    ) -> Result<Handled, HandleError<A::Error>> {
        let stream = StreamId::new(A::STREAM_PREFIX, context.tenant, command.aggregate_id());
        let (state, version) = self.load::<A>(&stream).await?;

        let decision = DecisionContext {
            now: self.clock.now(),
            source: context.source.clone(),
        };
        let events = state
            .decide(&command, &decision)
            .map_err(HandleError::Rejected)?;
        let new_events = stamp::<A>(&stream, version, &events, context, &decision)?;

        self.store
            .append(&stream, version, &new_events)
            .await
            .map_err(|error| match error {
                AppendError::Concurrency {
                    stream,
                    expected_version,
                } => HandleError::Concurrency {
                    stream,
                    expected_version,
                },
                source => HandleError::Append {
                    stream: stream.clone(),
                    source,
                },
            })?;
        Ok(Handled {
            version: new_events
                .last()
                .map_or(version, |event| event.stream_version),
            event_ids: new_events.iter().map(|event| event.event_id).collect(),
            stream,
        })
    }

    /// Replays a stream into the aggregate's state. Returns the state and the version it was
    /// rebuilt at, zero for a stream with no events.
    pub async fn load<A: Aggregate>(
        &self,
        stream: &StreamId,
    ) -> Result<(A, u32), HandleError<A::Error>> {
        let recorded =
            self.store
                .read_stream(stream, 0)
                .await
                .map_err(|source| HandleError::Read {
                    stream: stream.clone(),
                    source,
                })?;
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
}

// The first event names the command as its cause; each later event names the one before it
// (Chapter 8), so a correlation trace reads as a chain rather than a fan.
fn stamp<A: Aggregate>(
    stream: &StreamId,
    version: u32,
    events: &[A::Event],
    context: &CommandContext,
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
                idempotency_key: None,
                command_fingerprint: None,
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
