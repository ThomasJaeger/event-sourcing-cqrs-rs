//! Loading and saving a process manager's own stream through the process-manager append path.

use kernel::{
    AppendError, Clock, CodecError, EventCodec, EventMetadata, EventStore, NewEvent, ReadError,
    StreamId, TenantId, UnexpectedEvent, whole_stream,
};
use uuid::Uuid;

use crate::process::{Cause, Process, ProcessManager};

/// Why a process could not be loaded or saved.
#[derive(Debug, thiserror::Error)]
pub enum RepositoryError {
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
    Corrupt {
        stream: StreamId,
        version: u32,
        #[source]
        source: UnexpectedEvent,
    },
    #[error("a recorded event could not be encoded")]
    Encode(#[source] CodecError),
    /// Another delivery saved the same process first. Nothing was appended, and the events stay
    /// pending; the message is delivered again and the reaction runs against the newer state.
    #[error("Concurrency conflict on stream {stream} at expected version {expected_version}.")]
    Concurrency {
        stream: StreamId,
        expected_version: u32,
    },
    #[error("the event store refused or failed the append to stream {stream}")]
    Append {
        stream: StreamId,
        #[source]
        source: AppendError,
    },
}

/// Loads process managers from their streams and saves what they record, as C#'s
/// `ProcessManagerRepository` does.
#[derive(Debug)]
pub struct ProcessManagerRepository<S, C> {
    store: S,
    clock: C,
}

impl<S: EventStore, C: Clock> ProcessManagerRepository<S, C> {
    pub fn new(store: S, clock: C) -> Self {
        Self { store, clock }
    }

    pub fn store(&self) -> &S {
        &self.store
    }

    /// Replays one instance from its stream, or returns a new process when the stream is empty.
    pub async fn load<P: ProcessManager>(
        &self,
        tenant: TenantId,
        id: Uuid,
    ) -> Result<Process<P>, RepositoryError> {
        let stream = StreamId::new(P::STREAM_PREFIX, tenant, id);
        let recorded = self
            .store
            .read_process_manager_stream(&stream, 0)
            .await
            .and_then(|events| whole_stream(&stream, events))
            .map_err(|source| RepositoryError::Read {
                stream: stream.clone(),
                source,
            })?;
        let mut history = Vec::with_capacity(recorded.len());
        for stored in recorded {
            let event = P::Event::decode(&stored.event_type, stored.event_version, &stored.payload)
                .map_err(|source| RepositoryError::Undecodable {
                    stream: stream.clone(),
                    version: stored.stream_version,
                    source,
                })?;
            history.push(event);
        }
        Process::replay(stream, history).map_err(|error| RepositoryError::Corrupt {
            stream: error.stream,
            version: error.version,
            source: error.source,
        })
    }

    /// Appends the process's pending events after the version it reached, stamped with the
    /// message that caused them, then marks them stored. Nothing pending appends nothing.
    pub async fn save<P: ProcessManager>(
        &self,
        process: &mut Process<P>,
        cause: &Cause,
    ) -> Result<(), RepositoryError> {
        if process.pending().is_empty() {
            return Ok(());
        }
        let events = self.stamp(process, cause)?;
        let stream = process.stream().clone();
        self.store
            .append_process_manager_events(&stream, process.version(), &events)
            .await
            .map_err(|error| match error {
                AppendError::Concurrency {
                    stream,
                    expected_version,
                } => RepositoryError::Concurrency {
                    stream,
                    expected_version,
                },
                source => RepositoryError::Append { stream, source },
            })?;
        process.mark_stored();
        Ok(())
    }

    // C# stamps a process manager's events from the message that caused them: the first event
    // names that message as its cause, and each later one names the event before it (Chapter 8).
    // The actor and source are the process manager's own. No idempotency key: the process
    // manager's stream version is what makes a redelivery safe.
    fn stamp<P: ProcessManager>(
        &self,
        process: &Process<P>,
        cause: &Cause,
    ) -> Result<Vec<NewEvent>, RepositoryError> {
        let now = self.clock.now();
        let mut stamped: Vec<NewEvent> = Vec::with_capacity(process.pending().len());
        for (offset, event) in (1..).zip(process.pending()) {
            let event_id = Uuid::new_v4();
            let metadata = match stamped.last() {
                None => EventMetadata {
                    event_id,
                    correlation_id: cause.correlation_id,
                    causation_id: cause.event_id,
                    actor_id: P::ACTOR.id,
                    source: P::ACTOR.service_name.to_owned(),
                    occurred_utc: now,
                    tenant: cause.tenant,
                    idempotency_key: None,
                    command_fingerprint: None,
                },
                Some(previous) => previous.metadata.caused(event_id, now),
            };
            stamped.push(NewEvent {
                stream_id: process.stream().clone(),
                stream_version: process.version().saturating_add(offset),
                event_id,
                event_type: event.event_type().to_owned(),
                event_version: event.event_version(),
                payload: event.encode().map_err(RepositoryError::Encode)?,
                metadata,
                occurred_utc: now,
            });
        }
        Ok(stamped)
    }
}
