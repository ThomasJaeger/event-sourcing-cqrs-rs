//! An event store held in memory, behind the same port and the same contract as the durable
//! adapters, and an idempotency store, a workflow lock and a delay queue beside it. Tests and
//! demos compose them. No host does: they forget everything when the process ends, the store
//! serializes every append behind one lock, and the workflow lock excludes holders within one
//! process only.

mod delay;
mod idempotency;
mod lock;

use std::collections::{HashMap, HashSet};
use std::sync::{Mutex, MutexGuard};

use kernel::{
    AppendError, BoxError, EventStore, NewEvent, ReadError, RecordedEvent, StreamId, StreamWindow,
    validate_append, validate_process_manager_append,
};
use uuid::Uuid;

pub use delay::{DelayedCommand, InMemoryDelayQueue, Quarantined, Standing};
pub use idempotency::InMemoryIdempotencyStore;
pub use lock::{HeldKey, InMemoryWorkflowLock};

#[derive(Debug, Default)]
pub struct InMemoryEventStore {
    log: Mutex<Log>,
}

/// The global log in commit order. An event's global position is its index plus one, which keeps
/// positions dense here; the durable stores only promise that they rise.
#[derive(Debug, Default)]
struct Log {
    events: Vec<RecordedEvent>,
    streams: HashMap<StreamId, Vec<usize>>,
    event_ids: HashSet<Uuid>,
}

impl InMemoryEventStore {
    fn lock(&self) -> Result<MutexGuard<'_, Log>, BoxError> {
        // A poisoned lock means a thread panicked mid-append. The log may hold half a batch, so
        // every later call fails instead of serving it.
        self.log
            .lock()
            .map_err(|_| "the in-memory event store's lock is poisoned".into())
    }
}

impl EventStore for InMemoryEventStore {
    async fn append(
        &self,
        stream: &StreamId,
        expected_version: u32,
        events: &[NewEvent],
    ) -> Result<(), AppendError> {
        validate_append(stream, expected_version, events)?;
        if events.is_empty() {
            return Ok(());
        }
        self.lock()
            .map_err(AppendError::Storage)?
            .append(stream, expected_version, events)
    }

    async fn read_stream(
        &self,
        stream: &StreamId,
        after_version: u32,
    ) -> Result<Vec<RecordedEvent>, ReadError> {
        Ok(self
            .lock()
            .map_err(ReadError::Storage)?
            .read(stream, after_version))
    }

    async fn read_stream_window(
        &self,
        stream: &StreamId,
        max_count: u32,
    ) -> Result<StreamWindow, ReadError> {
        Ok(self
            .lock()
            .map_err(ReadError::Storage)?
            .window(stream, max_count))
    }

    async fn read_all(
        &self,
        after_position: i64,
        max_count: u32,
    ) -> Result<Vec<RecordedEvent>, ReadError> {
        let log = self.lock().map_err(ReadError::Storage)?;
        let skip = usize::try_from(after_position).unwrap_or(0);
        Ok(log
            .events
            .iter()
            .skip(skip)
            .filter(|event| !event.stream_id.is_process_manager())
            .take(max_count as usize)
            .cloned()
            .collect())
    }

    // One log for both kinds of stream, as one table holds both in the durable stores. There is
    // no outbox here to leave out.
    async fn append_process_manager_events(
        &self,
        stream: &StreamId,
        expected_version: u32,
        events: &[NewEvent],
    ) -> Result<(), AppendError> {
        validate_process_manager_append(stream, expected_version, events)?;
        if events.is_empty() {
            return Ok(());
        }
        self.lock()
            .map_err(AppendError::Storage)?
            .append(stream, expected_version, events)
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
        Ok(self
            .lock()
            .map_err(ReadError::Storage)?
            .read(stream, after_version))
    }
}

impl Log {
    fn read(&self, stream: &StreamId, after_version: u32) -> Vec<RecordedEvent> {
        let Some(indexes) = self.streams.get(stream) else {
            return Vec::new();
        };
        indexes
            .iter()
            .map(|&index| &self.events[index])
            .filter(|event| event.stream_version > after_version)
            .cloned()
            .collect()
    }

    fn window(&self, stream: &StreamId, max_count: u32) -> StreamWindow {
        let Some(indexes) = self.streams.get(stream) else {
            return StreamWindow::default();
        };
        let window = max_count as usize;
        StreamWindow {
            events: indexes
                .iter()
                .take(window)
                .map(|&index| self.events[index].clone())
                .collect(),
            has_more: indexes.len() > window,
        }
    }

    fn append(
        &mut self,
        stream: &StreamId,
        expected_version: u32,
        events: &[NewEvent],
    ) -> Result<(), AppendError> {
        let head = self.streams.get(stream).map_or(0, Vec::len);
        if head as u64 != u64::from(expected_version) {
            return Err(AppendError::Concurrency {
                stream: stream.clone(),
                expected_version,
            });
        }
        let mut batch_ids = HashSet::with_capacity(events.len());
        if events.iter().any(|event| {
            self.event_ids.contains(&event.event_id) || !batch_ids.insert(event.event_id)
        }) {
            return Err(AppendError::DuplicateEventId {
                stream: stream.clone(),
            });
        }

        for event in events {
            let index = self.events.len();
            let global_position = i64::try_from(index + 1)
                .map_err(|_| AppendError::Storage("the in-memory log is full".into()))?;
            self.events
                .push(RecordedEvent::recorded(event.clone(), global_position));
            self.streams.entry(stream.clone()).or_default().push(index);
            self.event_ids.insert(event.event_id);
        }
        Ok(())
    }
}
