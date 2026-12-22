//! The event store over the KurrentDB client: C#'s `KurrentEventStore`. Pattern from Chapter 8.

use std::collections::HashSet;
use std::future::Future;
use std::time::Duration;

use kernel::{
    AppendError, EventStore, NewEvent, ReadError, RecordedEvent, StreamId, StreamWindow,
    validate_append, validate_process_manager_append,
};
use kurrentdb::{
    AppendToStreamOptions, Position, ReadAllOptions, ReadStream, ReadStreamOptions, StreamPosition,
    StreamState, SubscriptionFilter,
};

use crate::connection::{KurrentConnection, KurrentError};
use crate::record::{event_data, follows, global_position, recorded};

/// Keeps the server's own streams (`$`) and the process managers' (`pm-`) out of a read of the
/// whole log and out of the subscription. C#'s expression, which the server evaluates.
const AGGREGATE_STREAMS: &str = r"^(?!\$)(?!pm-)";

#[derive(Clone, Debug)]
pub struct KurrentEventStore {
    connection: KurrentConnection,
}

impl KurrentEventStore {
    pub fn new(connection: KurrentConnection) -> Self {
        Self { connection }
    }
}

impl EventStore for KurrentEventStore {
    async fn append(
        &self,
        stream: &StreamId,
        expected_version: u32,
        events: &[NewEvent],
    ) -> Result<(), AppendError> {
        validate_append(stream, expected_version, events)?;
        self.append_records(stream, expected_version, events).await
    }

    async fn read_stream(
        &self,
        stream: &StreamId,
        after_version: u32,
    ) -> Result<Vec<RecordedEvent>, ReadError> {
        self.read_records(stream, after_version).await
    }

    async fn read_stream_window(
        &self,
        stream: &StreamId,
        max_count: u32,
    ) -> Result<StreamWindow, ReadError> {
        let options = ReadStreamOptions::default().max_count(max_count as usize + 1);
        self.collect_window(stream, options, max_count as usize)
            .await
    }

    async fn read_all(
        &self,
        after_position: i64,
        max_count: u32,
    ) -> Result<Vec<RecordedEvent>, ReadError> {
        self.read_log(after_position, max_count as usize).await
    }

    // The same stream and expected revision as an aggregate's append. KurrentDB has no outbox on
    // either path, and the `pm-` prefix keeps the events out of the subscription.
    async fn append_process_manager_events(
        &self,
        stream: &StreamId,
        expected_version: u32,
        events: &[NewEvent],
    ) -> Result<(), AppendError> {
        validate_process_manager_append(stream, expected_version, events)?;
        self.append_records(stream, expected_version, events).await
    }

    async fn read_process_manager_stream(
        &self,
        stream: &StreamId,
        after_version: u32,
    ) -> Result<Vec<RecordedEvent>, ReadError> {
        if !stream.is_process_manager() {
            return Err(ReadError::NotAProcessManagerStream {
                stream: stream.clone(),
            });
        }
        self.read_records(stream, after_version).await
    }
}

impl KurrentEventStore {
    async fn append_records(
        &self,
        stream: &StreamId,
        expected_version: u32,
        events: &[NewEvent],
    ) -> Result<(), AppendError> {
        if events.is_empty() {
            return Ok(());
        }
        // KurrentDB would store both. It looks for a repeated id only when a whole append is
        // sent again.
        let mut ids = HashSet::new();
        if !events.iter().all(|event| ids.insert(event.event_id)) {
            return Err(AppendError::DuplicateEventId {
                stream: stream.clone(),
            });
        }
        let records = events
            .iter()
            .map(event_data)
            .collect::<Result<Vec<_>, _>>()
            .map_err(append_failed)?;
        let mut options =
            AppendToStreamOptions::default().stream_state(expected_state(expected_version));
        if let Some(credentials) = self.connection.credentials() {
            options = options.authenticated(credentials);
        }

        let lease = self.connection.lease().map_err(append_failed)?;
        // Boxed, because the client's futures are large and every async function above this one
        // would hold them too.
        let appending = Box::pin(
            lease
                .client
                .append_to_stream(stream.as_str(), &options, records),
        );
        match within(self.connection.settings().append_deadline(), appending).await {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(kurrentdb::Error::WrongExpectedVersion { .. })) => {
                Err(AppendError::Concurrency {
                    stream: stream.clone(),
                    expected_version,
                })
            }
            Ok(Err(error)) => Err(append_failed(self.connection.failed(&lease, error))),
            Err(timed_out) => Err(append_failed(timed_out)),
        }
    }

    async fn read_records(
        &self,
        stream: &StreamId,
        after_version: u32,
    ) -> Result<Vec<RecordedEvent>, ReadError> {
        // Versions count from one and revisions from zero, so the first event after version n has
        // revision n.
        let options = ReadStreamOptions::default()
            .position(StreamPosition::Position(u64::from(after_version)));
        Ok(self
            .collect_window(stream, options, usize::MAX)
            .await?
            .events)
    }

    /// The first `window` events a stream read answers, and whether it answered more.
    async fn collect_window(
        &self,
        stream: &StreamId,
        mut options: ReadStreamOptions,
        window: usize,
    ) -> Result<StreamWindow, ReadError> {
        if let Some(credentials) = self.connection.credentials() {
            options = options.authenticated(credentials);
        }
        let lease = self.connection.lease().map_err(read_failed)?;
        let failed = |error| read_failed(self.connection.failed(&lease, error));
        let mut read = Box::pin(lease.client.read_stream(stream.as_str(), &options))
            .await
            .map_err(failed)?;
        let mut answer = StreamWindow::default();
        loop {
            match read.next().await {
                Ok(Some(_)) if answer.events.len() == window => answer.has_more = true,
                Ok(Some(event)) => answer.events.push(recorded(&event)?),
                // A stream no event was ever written to is an empty history, not a failure.
                Ok(None) | Err(kurrentdb::Error::ResourceNotFound) => return Ok(answer),
                Err(error) => return Err(failed(error)),
            }
        }
    }

    async fn read_log(
        &self,
        after_position: i64,
        max_count: usize,
    ) -> Result<Vec<RecordedEvent>, ReadError> {
        let lease = self.connection.lease().map_err(read_failed)?;
        let failed = |error| read_failed(self.connection.failed(&lease, error));
        // A read from a position answers the event on it, so one more is asked for and that one
        // is dropped here.
        let mut read = open_log(
            &self.connection,
            &lease.client,
            after_position,
            max_count.saturating_add(1),
        )
        .await
        .map_err(failed)?;
        let mut events: Vec<RecordedEvent> = Vec::new();
        while let Some(event) = read.next().await.map_err(failed)? {
            let position = global_position(&event).map_err(read_failed)?;
            if position <= after_position {
                continue;
            }
            if events.len() == max_count {
                break;
            }
            let last = events.last().map(|previous| previous.global_position);
            follows(last, position).map_err(read_failed)?;
            events.push(recorded(&event)?);
        }
        Ok(events)
    }
}

/// Starts reading the log forwards from a position, that position included, through the filter on
/// the aggregates' streams.
pub(crate) async fn open_log(
    connection: &KurrentConnection,
    client: &kurrentdb::Client,
    position: i64,
    max_count: usize,
) -> Result<ReadStream, kurrentdb::Error> {
    let mut options = ReadAllOptions::default()
        .position(log_position(position))
        .filter(aggregate_streams())
        .max_count(max_count);
    if let Some(credentials) = connection.credentials() {
        options = options.authenticated(credentials);
    }
    Box::pin(client.read_all(&options)).await
}

pub(crate) fn aggregate_streams() -> SubscriptionFilter {
    SubscriptionFilter::on_stream_name().regex(AGGREGATE_STREAMS)
}

/// Where the log stands at a global position, which is a commit position. Every event's prepare
/// position equals its commit position, and C# rebuilds the pair the same way.
pub(crate) fn log_position(position: i64) -> StreamPosition<Position> {
    match u64::try_from(position) {
        Ok(position) if position > 0 => StreamPosition::Position(Position {
            commit: position,
            prepare: position,
        }),
        _ => StreamPosition::Start,
    }
}

/// The version an append expects, as KurrentDB counts it: no stream for zero, and otherwise the
/// revision of the last event, one less than its version.
fn expected_state(expected_version: u32) -> StreamState {
    match expected_version.checked_sub(1) {
        None => StreamState::NoStream,
        Some(revision) => StreamState::StreamRevision(u64::from(revision)),
    }
}

/// The server is told the deadline too, and would end the append itself. This covers a server that
/// stopped answering.
async fn within<T>(
    deadline: Option<Duration>,
    operation: impl Future<Output = T>,
) -> Result<T, KurrentError> {
    match deadline {
        None => Ok(operation.await),
        Some(deadline) => tokio::time::timeout(deadline, operation)
            .await
            .map_err(|_| KurrentError::TimedOut(deadline)),
    }
}

fn append_failed(error: KurrentError) -> AppendError {
    AppendError::Storage(Box::new(error))
}

fn read_failed(error: KurrentError) -> ReadError {
    ReadError::Storage(Box::new(error))
}
