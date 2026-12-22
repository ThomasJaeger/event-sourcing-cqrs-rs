//! Executable Given-When-Then specifications (ADR 0004).
//!
//! An aggregate's behavior is written down once, as JSON under `specs/{context}/`, in the same
//! wire format the event store holds. [`verify`] replays each scenario's `given` events through
//! `evolve`, runs the `when` command through `decide`, and compares the outcome with `then`. A
//! recorded event must equal the expected one and encode to the same text, because a value can
//! compare looser than it is stored: Money counts 12.5 and 12.50 as one amount.
//!
//! It also checks the specification itself, because an agent implementing a model is only as
//! constrained as the specification is complete:
//!
//! * every rejecting scenario names a declared invariant, and every invariant is pinned by at
//!   least one rejecting scenario;
//! * every command the aggregate accepts succeeds in at least one scenario;
//! * every event the aggregate records today is recorded by at least one scenario;
//! * every recorded event survives its own encoding and applies back onto the state that decided
//!   it, and every command survives its own.
//!
//! [`verify_process_manager`] does the same for a process manager: it builds the world a scenario
//! describes, delivers one event or timeout, and compares every effect of the reaction, in order
//! (ADR 0006).
//!
//! [`verify_read_model`] does the same for a read model: it delivers stored events at their
//! positions to an empty store and compares the checkpoint and every row a reader then finds
//! (ADR 0007). It runs against any `ProjectionStore`, in memory or in PostgreSQL.
//!
//! The file is language-neutral on purpose. Commands and events are addressed by wire name and
//! carry wire-format JSON, so another implementation of the same model can run the same file.

mod checks;
mod model;
mod read_model;
mod report;
mod workflow;

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use kernel::{Aggregate, CodecError, Command, DecisionContext, DomainError, EventCodec};

use model::{ExpectedEvent, ExpectedRejection, Scenario, Specification, Then};
pub use read_model::{ReadModelSummary, verify_read_model};
pub use report::{Report, Summary};
pub use workflow::{WorkflowSummary, verify_process_manager};

/// Loads the specification at `path` and runs every scenario against `A`.
///
/// Returns a summary when every scenario passes and the specification is complete, or a report
/// listing every problem found. All scenarios run even after one fails.
pub fn verify<A: Aggregate>(path: impl AsRef<Path>) -> Result<Summary, Report> {
    let path = path.as_ref();
    let text = std::fs::read_to_string(path)
        .map_err(|error| Report::unreadable(path, format!("cannot read the file: {error}")))?;
    let specification: Specification = serde_json::from_str(&text)
        .map_err(|error| Report::unreadable(path, format!("not a valid specification: {error}")))?;

    let mut report = Report::new(path);
    check_aggregate_name::<A>(&specification, &mut report);
    check_scenario_names(&specification, &mut report);
    check_invariant_coverage(&specification, &mut report);
    check_codec_lists::<A>(&mut report);

    let mut covered = Coverage::default();
    for scenario in &specification.scenarios {
        match run_scenario::<A>(&specification, scenario) {
            Ok(outcome) => covered.record(scenario, outcome),
            Err(problem) => report.scenario_failed(&scenario.name, problem),
        }
    }
    covered.check::<A>(&mut report);

    report.into_result(Summary {
        scenarios: specification.scenarios.len(),
        invariants: specification.invariants.len(),
    })
}

fn check_aggregate_name<A: Aggregate>(specification: &Specification, report: &mut Report) {
    if specification.aggregate != A::NAME {
        report.specification_problem(format!(
            "the file specifies '{}' but is being run against '{}'",
            specification.aggregate,
            A::NAME
        ));
    }
}

fn check_scenario_names(specification: &Specification, report: &mut Report) {
    let mut names = BTreeSet::new();
    for scenario in &specification.scenarios {
        if !names.insert(scenario.name.as_str()) {
            report
                .specification_problem(format!("scenario name '{}' is used twice", scenario.name));
        }
    }
}

fn check_invariant_coverage(specification: &Specification, report: &mut Report) {
    let mut pinned: BTreeMap<&str, usize> = BTreeMap::new();
    for invariant in &specification.invariants {
        if pinned.insert(invariant.id.as_str(), 0).is_some() {
            report.specification_problem(format!("invariant '{}' is declared twice", invariant.id));
        }
    }

    for scenario in &specification.scenarios {
        let rejects = matches!(scenario.then, Then::Rejected(_));
        match (&scenario.invariant, rejects) {
            (Some(id), true) => match pinned.get_mut(id.as_str()) {
                Some(count) => *count += 1,
                None => report.scenario_failed(
                    &scenario.name,
                    format!("names invariant '{id}', which the file does not declare"),
                ),
            },
            (None, true) => report.scenario_failed(
                &scenario.name,
                "is a rejection but names no invariant".into(),
            ),
            (Some(id), false) => report.scenario_failed(
                &scenario.name,
                format!("accepts the command but names invariant '{id}'; only rejections pin one"),
            ),
            (None, false) => {}
        }
    }

    for (id, count) in pinned {
        if count == 0 {
            report.specification_problem(format!(
                "invariant '{id}' has no rejecting scenario pinning it"
            ));
        }
    }
}

// The wire-name lists are written by hand beside the matches that use them. A name the list
// carries but the decoder does not know is a broken codec, caught before any scenario runs.
fn check_codec_lists<A: Aggregate>(report: &mut Report) {
    for event_type in <A::Event as EventCodec>::EVENT_TYPES {
        if A::Event::current_version(event_type).is_none() {
            report.specification_problem(format!(
                "EVENT_TYPES lists '{event_type}' but current_version does not know it"
            ));
        }
    }
    for command_type in <A::Command as Command>::COMMAND_TYPES {
        if let Err(CodecError::UnknownCommandType { .. }) = A::Command::decode(command_type, "{}") {
            report.specification_problem(format!(
                "COMMAND_TYPES lists '{command_type}' but decode does not know it"
            ));
        }
    }
}

/// What one passing scenario exercised.
enum Outcome {
    Recorded(Vec<&'static str>),
    Rejected,
}

#[derive(Default)]
struct Coverage {
    accepted_commands: BTreeSet<String>,
    recorded_events: BTreeSet<&'static str>,
}

impl Coverage {
    fn record(&mut self, scenario: &Scenario, outcome: Outcome) {
        if let Outcome::Recorded(event_types) = outcome {
            self.accepted_commands.insert(scenario.when.command.clone());
            self.recorded_events.extend(event_types);
        }
    }

    fn check<A: Aggregate>(&self, report: &mut Report) {
        for command_type in <A::Command as Command>::COMMAND_TYPES {
            if !self.accepted_commands.contains(*command_type) {
                report.specification_problem(format!(
                    "no passing scenario shows '{command_type}' succeeding"
                ));
            }
        }
        for event_type in <A::Event as EventCodec>::EVENT_TYPES {
            if !self.recorded_events.contains(event_type) {
                report.specification_problem(format!("no passing scenario records '{event_type}'"));
            }
        }
    }
}

fn run_scenario<A: Aggregate>(
    specification: &Specification,
    scenario: &Scenario,
) -> Result<Outcome, String> {
    let mut state = replay_given::<A>(scenario)?;

    let command = A::Command::decode(&scenario.when.command, scenario.when.data.get())
        .map_err(|error| format!("when: {}", describe(&error)))?;
    if command.command_type() != scenario.when.command {
        return Err(format!(
            "when: '{}' decoded as a {} command",
            scenario.when.command,
            command.command_type()
        ));
    }
    command_round_trip::<A>(&command)?;
    let context = DecisionContext {
        now: scenario.when.now.unwrap_or(specification.defaults.now),
        source: scenario
            .when
            .source
            .clone()
            .unwrap_or_else(|| specification.defaults.source.clone()),
    };

    match (&scenario.then, state.decide(&command, &context)) {
        (Then::Events(expected), Ok(recorded)) => {
            compare_events::<A>(expected, &recorded)?;
            for event in &recorded {
                round_trip::<A>(event)?;
                state.evolve(event).map_err(|error| {
                    format!("a decided event does not apply to the state that decided it: {error}")
                })?;
            }
            Ok(Outcome::Recorded(
                recorded.iter().map(EventCodec::event_type).collect(),
            ))
        }
        (Then::Events(_), Err(error)) => Err(format!(
            "expected events, but {} was rejected with {}: {error}",
            command.command_type(),
            error.code()
        )),
        (Then::Rejected(expected), Err(error)) => {
            compare_rejection(expected, &error).map(|()| Outcome::Rejected)
        }
        (Then::Rejected(expected), Ok(recorded)) => Err(format!(
            "expected rejection {}, but {} recorded {recorded:?}",
            expected.code,
            command.command_type()
        )),
    }
}

fn replay_given<A: Aggregate>(scenario: &Scenario) -> Result<A, String> {
    let mut state = A::default();
    for (index, given) in scenario.given.iter().enumerate() {
        let version = match given.version {
            Some(version) => version,
            None => A::Event::current_version(&given.event_type).ok_or_else(|| {
                format!(
                    "given[{index}]: '{}' is not an event of {}",
                    given.event_type,
                    A::NAME
                )
            })?,
        };
        let event = A::Event::decode(&given.event_type, version, given.data.get())
            .map_err(|error| format!("given[{index}]: {}", describe(&error)))?;
        if event.event_type() != given.event_type {
            return Err(format!(
                "given[{index}]: '{}' decoded as a {} event",
                given.event_type,
                event.event_type()
            ));
        }
        state
            .evolve(&event)
            .map_err(|error| format!("given[{index}]: {error}"))?;
    }
    Ok(state)
}

fn compare_events<A: Aggregate>(
    expected: &[ExpectedEvent],
    recorded: &[A::Event],
) -> Result<(), String> {
    let mut wanted = Vec::with_capacity(expected.len());
    for (index, event) in expected.iter().enumerate() {
        let version = A::Event::current_version(&event.event_type).ok_or_else(|| {
            format!(
                "then.events[{index}]: '{}' is not an event of {}",
                event.event_type,
                A::NAME
            )
        })?;
        let decoded = A::Event::decode(&event.event_type, version, event.data.get())
            .map_err(|error| format!("then.events[{index}]: {}", describe(&error)))?;
        wanted.push(decoded);
    }
    if wanted != recorded {
        return Err(format!(
            "expected events\n      {wanted:?}\n    but recorded\n      {recorded:?}"
        ));
    }
    compare_stored_forms::<A>(&wanted, recorded)
}

// A value's equality can be looser than its stored form: Money counts 12.5 and 12.50 as one
// amount but stores each at its own scale. The store keeps the bytes, so an event that equals the
// specification's must also encode to the same text.
fn compare_stored_forms<A: Aggregate>(
    wanted: &[A::Event],
    recorded: &[A::Event],
) -> Result<(), String> {
    for (index, (wanted, recorded)) in wanted.iter().zip(recorded).enumerate() {
        let specified = wanted
            .encode()
            .map_err(|error| format!("then.events[{index}]: {}", describe(&error)))?;
        let stored = recorded
            .encode()
            .map_err(|error| format!("then.events[{index}]: {}", describe(&error)))?;
        if specified != stored {
            return Err(format!(
                "then.events[{index}]: the recorded {} equals the specification's but would be \
                 stored differently\n      {stored}\n    where the specification stores\n      \
                 {specified}",
                recorded.event_type()
            ));
        }
    }
    Ok(())
}

// A command has a stored form too: C# keeps commands in its delay queue, and a process manager's
// sends are compared as the text they encode to. It must read back as the same command.
fn command_round_trip<A: Aggregate>(command: &A::Command) -> Result<(), String> {
    let encoded = command
        .encode()
        .map_err(|error| format!("when: {}", describe(&error)))?;
    let back = A::Command::decode(command.command_type(), encoded.as_str()).map_err(|error| {
        format!(
            "when: {} does not decode from its own encoding: {}",
            command.command_type(),
            describe(&error)
        )
    })?;
    if back != *command {
        return Err(format!(
            "when: {} changes in a round trip: {command:?} became {back:?}",
            command.command_type()
        ));
    }
    Ok(())
}

// Every recorded event must come back from its own encoding unchanged, under the storage name
// and version it claims. A variant wired to the wrong name or version fails here, before any
// adapter writes it.
fn round_trip<A: Aggregate>(event: &A::Event) -> Result<(), String> {
    if !<A::Event as EventCodec>::EVENT_TYPES.contains(&event.event_type()) {
        return Err(format!(
            "records '{}', which EVENT_TYPES does not list",
            event.event_type()
        ));
    }
    let payload = event.encode().map_err(|error| describe(&error))?;
    let back =
        A::Event::decode(event.event_type(), event.event_version(), &payload).map_err(|error| {
            format!(
                "{} does not decode from its own encoding: {}",
                event.event_type(),
                describe(&error)
            )
        })?;
    if back != *event {
        return Err(format!(
            "{} changes in a round trip: {event:?} became {back:?}",
            event.event_type()
        ));
    }
    Ok(())
}

fn compare_rejection<E: DomainError>(
    expected: &ExpectedRejection,
    error: &E,
) -> Result<(), String> {
    if error.code() != expected.code {
        return Err(format!(
            "expected rejection {}, but got {}: {error}",
            expected.code,
            error.code()
        ));
    }
    match &expected.message {
        Some(message) if *message != error.to_string() => Err(format!(
            "rejection {} has message\n      {error}\n    but the specification says\n      {message}",
            expected.code
        )),
        _ => Ok(()),
    }
}

pub(crate) fn describe(error: &dyn std::error::Error) -> String {
    let mut text = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        text.push_str(": ");
        text.push_str(&cause.to_string());
        source = cause.source();
    }
    text
}
