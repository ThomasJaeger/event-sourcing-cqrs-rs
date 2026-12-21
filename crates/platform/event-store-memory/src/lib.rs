//! An event store held in memory, behind the same port and the same contract as the durable
//! adapters. Tests and demos compose it. No host does: it forgets everything when the process
//! ends, and it serializes every append behind one lock.

use std::collections::{HashMap, HashSet};
use std::sync::{Mutex, MutexGuard};

use kernel::{
    AppendError, BoxError, EventStore, NewEvent, ReadError, RecordedEvent, StreamId,
    validate_append,
};
use uuid::Uuid;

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
        let log = self.lock().map_err(ReadError::Storage)?;
        let Some(indexes) = log.streams.get(stream) else {
            return Ok(Vec::new());
        };
        Ok(indexes
            .iter()
            .map(|&index| &log.events[index])
            .filter(|event| event.stream_version > after_version)
            .cloned()
            .collect())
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
}

impl Log {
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
