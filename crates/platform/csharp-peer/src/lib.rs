//! The Rust side of the cross-checks that run C#'s event-store adapters and this edition's on one
//! server (`tools/csharp-*-cross-check`). Each adapter has an example, such as `kurrent_peer`, that the C# side starts
//! for one call: its argument names the call, its input is JSON on standard input and
//! its answer one line of JSON on standard output.
//!
//! What every adapter answers the same way is here: storing and reading events through the
//! [`EventStore`] port, and the shapes both sides write them in. Only ever a dev-dependency.

use std::convert::Infallible;
use std::io::{self, Read as _, Write as _};
use std::process::ExitCode;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, SystemTime};

use kernel::{
    AppendError, BoxError, DispatchCheckpoint, EventBus, EventMetadata, EventStore, NewEvent,
    RecordedEvent, RelayedEvent, StreamId, Timestamp, as_system_text_json, error_chain,
};
use serde::{Deserialize, Serialize};
use tokio::sync::Semaphore;
use uuid::Uuid;

/// Runs the call the first argument names and writes its answer, or says on standard error why it
/// has none.
pub async fn run(answer: impl AsyncFnOnce(&str) -> Result<String, BoxError>) -> ExitCode {
    let done = match std::env::args().nth(1) {
        Some(call) => answer(&call).await,
        None => Err("name a call".into()),
    };
    match done {
        Ok(answer) => match writeln!(io::stdout().lock(), "{answer}") {
            Ok(()) => ExitCode::SUCCESS,
            Err(_) => ExitCode::FAILURE,
        },
        Err(error) => {
            writeln!(io::stderr().lock(), "{}", error_chain(&*error)).unwrap_or_default();
            ExitCode::FAILURE
        }
    }
}

/// Answers a call on the event store alone: `append`, `contend`, `read` or `read-all`.
pub async fn event_call(call: &str, store: &impl EventStore) -> Result<String, BoxError> {
    match call {
        "append" => append(store, read()?).await,
        "contend" => contend(store, read()?).await,
        "read" => read_streams(store, read()?).await,
        "read-all" => read_all(store).await,
        other => Err(format!("'{other}' is not a call").into()),
    }
}

/// An event as both programs write it: the payload and the metadata as text, so neither side's
/// JSON reader touches them on the way.
#[derive(Deserialize, Serialize)]
struct Event {
    #[serde(default)]
    global_position: i64,
    stream_id: String,
    stream_version: u32,
    event_id: Uuid,
    event_type: String,
    event_version: u16,
    payload: String,
    metadata: String,
    occurred_utc: Timestamp,
}

/// An event a relay offered. It names no stream, because an outbox row holds none.
#[derive(Debug, Serialize)]
pub struct Relayed {
    global_position: i64,
    event_type: String,
    event_version: u16,
    payload: String,
    metadata: String,
    occurred_utc: Timestamp,
}

#[derive(Deserialize)]
struct Contest {
    event: Event,
    appends: u32,
}

async fn append(store: &impl EventStore, events: Vec<Event>) -> Result<String, BoxError> {
    let events = events
        .into_iter()
        .map(new_event)
        .collect::<Result<Vec<_>, _>>()?;
    for batch in events.chunk_by(|a, b| a.stream_id == b.stream_id) {
        let Some(first) = batch.first() else { continue };
        let expected = first.stream_version.saturating_sub(1);
        if first.stream_id.is_process_manager() {
            store
                .append_process_manager_events(&first.stream_id, expected, batch)
                .await?;
        } else {
            store.append(&first.stream_id, expected, batch).await?;
        }
    }
    written(&events.len())
}

/// Appends one event at a time to a stream another process appends to at once, reading the head
/// again whenever that process got there first. Answers how often it did.
async fn contend(store: &impl EventStore, contest: Contest) -> Result<String, BoxError> {
    let template = new_event(contest.event)?;
    let stream = template.stream_id.clone();
    let mut lost = 0_u32;
    let mut landed = 0;
    let mut head = 0;
    while landed < contest.appends {
        let event_id = Uuid::new_v4();
        let event = NewEvent {
            stream_version: head + 1,
            event_id,
            metadata: EventMetadata {
                event_id,
                ..template.metadata.clone()
            },
            ..template.clone()
        };
        match store.append(&stream, head, &[event]).await {
            Ok(()) => {
                landed += 1;
                head += 1;
            }
            Err(AppendError::Concurrency { .. }) => {
                lost += 1;
                head = store
                    .read_stream(&stream, head)
                    .await?
                    .last()
                    .map_or(head, |event| event.stream_version);
            }
            Err(error) => return Err(error.into()),
        }
    }
    written(&lost)
}

async fn read_streams(store: &impl EventStore, streams: Vec<String>) -> Result<String, BoxError> {
    let mut read = Vec::new();
    for stream in &streams {
        let stream = StreamId::parse(stream)?;
        read.extend(if stream.is_process_manager() {
            store.read_process_manager_stream(&stream, 0).await?
        } else {
            store.read_stream(&stream, 0).await?
        });
    }
    written(&stored(read)?)
}

async fn read_all(store: &impl EventStore) -> Result<String, BoxError> {
    written(&stored(store.read_all(0, 10_000).await?)?)
}

#[derive(Deserialize)]
struct Follow {
    after: i64,
    events: u32,
}

#[derive(Serialize)]
struct Followed {
    delivered: Vec<Relayed>,
    checkpoint: i64,
}

/// Answers `follow`: runs a dispatch that keeps a checkpoint, from the one the call names, until it
/// has recorded so many events as delivered.
pub async fn follow<E>(
    dispatch: impl AsyncFnOnce(&Kept, &Heard<Relayed>) -> Result<Infallible, E>,
) -> Result<String, BoxError>
where
    BoxError: From<E>,
{
    let request: Follow = read()?;
    let bus = Heard::<Relayed>::default();
    let checkpoint = Kept {
        position: AtomicI64::new(request.after),
        delivered: Semaphore::new(0),
    };
    let enough = checkpoint.delivered.acquire_many(request.events);
    tokio::select! {
        ended = dispatch(&checkpoint, &bus) => {
            let Err(error) = ended;
            return Err(error.into());
        }
        reached = tokio::time::timeout(Duration::from_secs(20), enough) => drop(reached??),
    }
    written(&Followed {
        checkpoint: checkpoint.position.load(Ordering::Relaxed),
        delivered: bus.taken(),
    })
}

/// A checkpoint in memory, which counts the events recorded as delivered.
#[derive(Debug)]
pub struct Kept {
    position: AtomicI64,
    delivered: Semaphore,
}

impl DispatchCheckpoint for &Kept {
    async fn position(&self) -> Result<i64, BoxError> {
        Ok(self.position.load(Ordering::Relaxed))
    }

    async fn delivered(&self, position: i64) -> Result<(), BoxError> {
        self.position.store(position, Ordering::Relaxed);
        self.delivered.add_permits(1);
        Ok(())
    }

    async fn passed(&self, position: i64) -> Result<(), BoxError> {
        self.position.store(position, Ordering::Relaxed);
        Ok(())
    }
}

/// Takes everything it is handed and keeps it to answer with.
#[derive(Debug)]
pub struct Heard<T>(Mutex<Vec<T>>);

impl<T> Default for Heard<T> {
    fn default() -> Self {
        Self(Mutex::new(Vec::new()))
    }
}

impl<T> Heard<T> {
    pub fn keep(&self, heard: T) {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(heard);
    }

    pub fn taken(self) -> Vec<T> {
        self.0.into_inner().unwrap_or_else(PoisonError::into_inner)
    }
}

impl EventBus for Heard<Relayed> {
    async fn publish(&self, event: &RelayedEvent) -> Result<(), BoxError> {
        self.keep(Relayed {
            global_position: event.global_position,
            event_type: event.event_type.clone(),
            event_version: event.event_version,
            payload: event.payload.clone(),
            metadata: metadata_text(&event.metadata)?,
            occurred_utc: event.occurred_utc,
        });
        Ok(())
    }
}

fn new_event(event: Event) -> Result<NewEvent, BoxError> {
    Ok(NewEvent {
        stream_id: StreamId::parse(&event.stream_id)?,
        stream_version: event.stream_version,
        event_id: event.event_id,
        event_type: event.event_type,
        event_version: event.event_version,
        payload: event.payload,
        metadata: serde_json::from_str(&event.metadata)?,
        occurred_utc: event.occurred_utc,
    })
}

fn stored(events: Vec<RecordedEvent>) -> Result<Vec<Event>, BoxError> {
    events
        .into_iter()
        .map(|event| {
            Ok(Event {
                global_position: event.global_position,
                stream_id: event.stream_id.to_string(),
                stream_version: event.stream_version,
                event_id: event.event_id,
                event_type: event.event_type,
                event_version: event.event_version,
                payload: event.payload,
                metadata: metadata_text(&event.metadata)?,
                occurred_utc: event.occurred_utc,
            })
        })
        .collect()
}

/// The metadata as this edition would store it again, so a member it read wrong shows.
fn metadata_text(metadata: &EventMetadata) -> Result<String, BoxError> {
    Ok(as_system_text_json(&serde_json::to_string(metadata)?))
}

/// The time by this machine's clock.
pub fn now() -> Timestamp {
    Timestamp::from_datetime(SystemTime::now().into())
}

/// The call's input.
pub fn read<T: for<'de> Deserialize<'de>>() -> Result<T, BoxError> {
    let mut input = String::new();
    io::stdin().read_to_string(&mut input)?;
    Ok(serde_json::from_str(&input)?)
}

/// The call's answer.
pub fn written(answer: &impl Serialize) -> Result<String, BoxError> {
    Ok(serde_json::to_string(answer)?)
}
