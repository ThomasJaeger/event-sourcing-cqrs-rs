//! The world one scenario describes, as the port its reaction runs against. It answers from the
//! scenario's `given`, `outcomes` and `minted`, and records every effect in the order the reaction
//! made it.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;

use kernel::codec::encode_command;
use kernel::{
    Aggregate, CodecError, Command, EventCodec, InvalidAppend, StreamId, TenantId, Timestamp,
};
use process_manager::{
    History, IdempotencyKey, PortError, Process, ProcessManager, Sent, Timeout, WorkflowPort,
};
use uuid::Uuid;

use crate::describe;
use crate::workflow::model::{Given, SendOutcome};

/// Reads a payload the specification wrote through the codec that wrote the recorded one, and
/// writes it back out. Two payloads then compare as the text the store would keep.
pub(crate) type Canonical = fn(kind: &str, data: &str) -> Result<String, String>;

/// One thing a reaction did to the world outside its own state.
pub(crate) enum Effect {
    Send {
        command: &'static str,
        key: String,
        payload: String,
        canonical: Canonical,
    },
    Schedule {
        command: &'static str,
        stream: String,
        step: &'static str,
        fire_at: Timestamp,
        payload: String,
        canonical: Canonical,
    },
    Cancel {
        stream: String,
        step: &'static str,
        reason: String,
    },
    Save {
        events: Vec<(&'static str, String)>,
    },
}

#[derive(Debug)]
struct StoredEvent {
    event_type: String,
    version: Option<u16>,
    payload: String,
}

enum Answer {
    Rejected(String),
    Conflict {
        stream: StreamId,
        expected_version: u32,
    },
    Failed(String),
}

/// A command pipeline that never answered, carrying the text the scenario gives it.
#[derive(Debug)]
struct PipelineFailure(String);

impl fmt::Display for PipelineFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for PipelineFailure {}

pub(crate) struct World<'a> {
    tenant: TenantId,
    streams: BTreeMap<String, Vec<StoredEvent>>,
    lookups: &'a BTreeMap<String, crate::model::UniqueMap<Uuid>>,
    outcomes: BTreeMap<String, Answer>,
    answered: BTreeSet<String>,
    minted: VecDeque<Uuid>,
    overdrawn: usize,
    effects: Vec<Effect>,
    problems: Vec<String>,
}

impl<'a> World<'a> {
    /// Builds the world, or lists everything wrong with how the scenario describes it.
    pub(crate) fn new(
        tenant: TenantId,
        given: &'a Given,
        outcomes: &[SendOutcome],
        minted: &[Uuid],
    ) -> Result<Self, Vec<String>> {
        let mut problems = Vec::new();
        let streams = given_streams(tenant, given, &mut problems);
        let outcomes = answers(outcomes, &mut problems);
        if !problems.is_empty() {
            return Err(problems);
        }
        Ok(Self {
            tenant,
            streams,
            lookups: &given.lookups.0,
            outcomes,
            answered: BTreeSet::new(),
            minted: minted.iter().copied().collect(),
            overdrawn: 0,
            effects: Vec::new(),
            problems: Vec::new(),
        })
    }

    pub(crate) fn effects(&self) -> &[Effect] {
        &self.effects
    }

    /// What the scenario set up but the reaction never touched, and what the reaction asked of the
    /// world that the scenario never set up.
    pub(crate) fn leftovers(&self) -> Vec<String> {
        let mut problems = self.problems.clone();
        for key in self.outcomes.keys() {
            if !self.answered.contains(key) {
                problems.push(format!(
                    "outcome for key '{key}' was never used: the reaction sent nothing under it"
                ));
            }
        }
        if !self.minted.is_empty() {
            let unused: Vec<String> = self.minted.iter().map(Uuid::to_string).collect();
            problems.push(format!(
                "the scenario mints {} id(s) the reaction never asked for: {}",
                unused.len(),
                unused.join(", ")
            ));
        }
        if self.overdrawn > 0 {
            problems.push(format!(
                "the reaction asked for {} more id(s) than the scenario mints",
                self.overdrawn
            ));
        }
        problems
    }

    fn decode<E: EventCodec>(
        stream: &StreamId,
        stored: &[StoredEvent],
    ) -> Result<Vec<E>, PortError> {
        let mut history = Vec::with_capacity(stored.len());
        for (version, event) in (1..).zip(stored) {
            let corrupt = |source: CodecError| PortError::Corrupt {
                stream: stream.clone(),
                version,
                source: Box::new(source),
            };
            let schema = event
                .version
                .or_else(|| E::current_version(&event.event_type))
                .ok_or_else(|| {
                    corrupt(CodecError::UnknownEventType {
                        event_type: event.event_type.clone(),
                    })
                })?;
            history.push(E::decode(&event.event_type, schema, &event.payload).map_err(corrupt)?);
        }
        Ok(history)
    }

    // A saved event must come back from its own encoding unchanged under the name it claims, the
    // same check an aggregate's recorded events pass.
    fn check_saved<P: ProcessManager>(&mut self, event: &P::Event, payload: &str) {
        let event_type = event.event_type();
        if !<P::Event as EventCodec>::EVENT_TYPES.contains(&event_type) {
            self.problems.push(format!(
                "saves '{event_type}', which Event::EVENT_TYPES does not list"
            ));
        }
        match P::Event::decode(event_type, event.event_version(), payload) {
            Ok(back) if back == *event => {}
            Ok(back) => self.problems.push(format!(
                "{event_type} changes in a round trip: {event:?} became {back:?}"
            )),
            Err(error) => self.problems.push(format!(
                "{event_type} does not decode from its own encoding: {}",
                describe(&error)
            )),
        }
    }
}

fn given_streams(
    tenant: TenantId,
    given: &Given,
    problems: &mut Vec<String>,
) -> BTreeMap<String, Vec<StoredEvent>> {
    let mut streams = BTreeMap::new();
    for stream in &given.streams {
        match StreamId::parse(&stream.stream) {
            Err(error) => problems.push(format!("given: {error}")),
            Ok(id) if id.tenant() != tenant => problems.push(format!(
                "given: stream '{id}' belongs to tenant {}, but the delivery is for tenant {tenant}",
                id.tenant()
            )),
            Ok(id) => {
                let events = stream
                    .events
                    .iter()
                    .map(|event| StoredEvent {
                        event_type: event.event_type.clone(),
                        version: event.version,
                        payload: event.data.get().to_owned(),
                    })
                    .collect();
                if streams.insert(id.to_string(), events).is_some() {
                    problems.push(format!("given: stream '{id}' is listed twice"));
                }
            }
        }
    }
    streams
}

fn answers(outcomes: &[SendOutcome], problems: &mut Vec<String>) -> BTreeMap<String, Answer> {
    let mut answers = BTreeMap::new();
    for outcome in outcomes {
        let answer = match (&outcome.rejected, &outcome.conflict, &outcome.failed) {
            (Some(message), None, None) => Answer::Rejected(message.clone()),
            (None, Some(conflict), None) => match StreamId::parse(&conflict.stream) {
                Ok(stream) => Answer::Conflict {
                    stream,
                    expected_version: conflict.expected_version,
                },
                Err(error) => {
                    problems.push(format!("outcomes: {error}"));
                    continue;
                }
            },
            (None, None, Some(message)) => Answer::Failed(message.clone()),
            _ => {
                problems.push(format!(
                    "outcomes: key '{}' needs exactly one of rejected, conflict and failed",
                    outcome.key
                ));
                continue;
            }
        };
        if answers.insert(outcome.key.clone(), answer).is_some() {
            problems.push(format!("outcomes: key '{}' is answered twice", outcome.key));
        }
    }
    answers
}

impl WorkflowPort for World<'_> {
    async fn history<A: Aggregate>(&mut self, id: Uuid) -> Result<History<A>, PortError> {
        let stream = StreamId::new(A::STREAM_PREFIX, self.tenant, id);
        let events = match self.streams.get(stream.as_str()) {
            None => Vec::new(),
            Some(stored) => Self::decode::<A::Event>(&stream, stored)?,
        };
        Ok(History::replay(&stream, events)?)
    }

    async fn load<P: ProcessManager>(&mut self, id: Uuid) -> Result<Process<P>, PortError> {
        let stream = StreamId::new(P::STREAM_PREFIX, self.tenant, id);
        let history = match self.streams.get(stream.as_str()) {
            None => Vec::new(),
            Some(stored) => Self::decode::<P::Event>(&stream, stored)?,
        };
        Ok(Process::replay(stream, history)?)
    }

    async fn save<P: ProcessManager>(&mut self, process: &mut Process<P>) -> Result<(), PortError> {
        if process.pending().is_empty() {
            return Ok(());
        }
        let stream = process.stream().clone();
        // The store refuses a process manager's events anywhere but a pm- stream, so the world
        // does too.
        if !stream.is_process_manager() {
            return Err(PortError::Failed(Box::new(
                InvalidAppend::NotAProcessManagerStream { stream },
            )));
        }
        let head = self.streams.get(stream.as_str()).map_or(0, Vec::len);
        if usize::try_from(process.version()).ok() != Some(head) {
            return Err(PortError::Conflict {
                expected_version: process.version(),
                stream,
            });
        }
        let mut saved = Vec::with_capacity(process.pending().len());
        for event in process.pending() {
            let payload = event
                .encode()
                .map_err(|error| PortError::Failed(Box::new(error)))?;
            self.check_saved::<P>(event, &payload);
            saved.push((event.event_type(), payload));
        }
        let stored = self.streams.entry(stream.as_str().to_owned()).or_default();
        for ((event_type, payload), event) in saved.iter().zip(process.pending()) {
            stored.push(StoredEvent {
                event_type: (*event_type).to_owned(),
                version: Some(event.event_version()),
                payload: payload.clone(),
            });
        }
        self.effects.push(Effect::Save { events: saved });
        process.mark_stored();
        Ok(())
    }

    async fn look_up(&mut self, table: &'static str, key: &str) -> Result<Option<Uuid>, PortError> {
        Ok(self
            .lookups
            .get(table)
            .and_then(|entries| entries.0.get(key))
            .copied())
    }

    async fn send<A: Aggregate>(
        &mut self,
        command: A::Command,
        key: &IdempotencyKey,
    ) -> Result<Sent, PortError> {
        let payload = command
            .encode()
            .map_err(|error| PortError::Failed(Box::new(error)))?;
        self.effects.push(Effect::Send {
            command: command.command_type(),
            key: key.to_string(),
            payload,
            canonical: canonical_command::<A>,
        });
        self.answered.insert(key.to_string());
        match self.outcomes.get(key.as_str()) {
            None => Ok(Sent::Accepted),
            Some(Answer::Rejected(message)) => Ok(Sent::Rejected {
                message: message.clone(),
            }),
            Some(Answer::Conflict {
                stream,
                expected_version,
            }) => Err(PortError::Conflict {
                stream: stream.clone(),
                expected_version: *expected_version,
            }),
            Some(Answer::Failed(message)) => Err(PortError::Failed(Box::new(PipelineFailure(
                message.clone(),
            )))),
        }
    }

    async fn schedule<T: Timeout>(
        &mut self,
        scheduled_by: &StreamId,
        step: &'static str,
        timeout: &T,
        fire_at: Timestamp,
    ) -> Result<(), PortError> {
        // The delay queue keys every schedule by its stream and step; a key it could not store
        // fails here as it would there.
        IdempotencyKey::for_step(scheduled_by, step)
            .map_err(|error| PortError::Failed(Box::new(error)))?;
        let payload = encode_command(T::COMMAND_TYPE, timeout)
            .map_err(|error| PortError::Failed(Box::new(error)))?;
        self.effects.push(Effect::Schedule {
            command: T::COMMAND_TYPE,
            stream: scheduled_by.to_string(),
            step,
            fire_at,
            payload,
            canonical: canonical_timeout::<T>,
        });
        Ok(())
    }

    async fn cancel(
        &mut self,
        scheduled_by: &StreamId,
        step: &'static str,
        reason: &str,
    ) -> Result<(), PortError> {
        self.effects.push(Effect::Cancel {
            stream: scheduled_by.to_string(),
            step,
            reason: reason.to_owned(),
        });
        Ok(())
    }

    fn new_id(&mut self) -> Uuid {
        self.minted.pop_front().unwrap_or_else(|| {
            // An id no specification lists, so any effect carrying it fails the comparison.
            self.overdrawn += 1;
            Uuid::from_u128(u128::MAX - self.overdrawn as u128)
        })
    }
}

fn canonical_command<A: Aggregate>(command_type: &str, data: &str) -> Result<String, String> {
    let command = A::Command::decode(command_type, data).map_err(|error| describe(&error))?;
    if command.command_type() != command_type {
        return Err(format!(
            "'{command_type}' reads as a {} command",
            command.command_type()
        ));
    }
    command.encode().map_err(|error| describe(&error))
}

fn canonical_timeout<T: Timeout>(command_type: &str, data: &str) -> Result<String, String> {
    let timeout: T =
        kernel::codec::decode_command(command_type, data).map_err(|error| describe(&error))?;
    encode_command(T::COMMAND_TYPE, &timeout).map_err(|error| describe(&error))
}

pub(crate) fn canonical_event<E: EventCodec>(
    event_type: &str,
    data: &str,
) -> Result<String, String> {
    let version = E::current_version(event_type)
        .ok_or_else(|| format!("'{event_type}' is not one of the process manager's events"))?;
    E::decode(event_type, version, data)
        .and_then(|event| event.encode())
        .map_err(|error| describe(&error))
}
