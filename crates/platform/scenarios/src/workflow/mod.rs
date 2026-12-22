//! Executable specifications for process managers (ADR 0006).
//!
//! A workflow scenario sets up a world (other aggregates' streams, the process manager's own
//! stream, lookup tables, how the command pipeline answers each key, the ids the reaction will
//! mint), delivers one event or timeout, and lists every effect the reaction makes, in order:
//! commands sent, timeouts scheduled and cancelled, and its own events saved. Order is behavior
//! here. A step that saves the id it minted before sending the command that carries it survives a
//! crash between the two; the same steps in the other order send a second command after one.

mod model;
mod world;

use std::collections::BTreeSet;
use std::future::Future;
use std::path::Path;
use std::pin::pin;
use std::task::{Context, Poll, Waker};

use kernel::{CodecError, EventCodec, TenantId};
use process_manager::{Cause, Message, ProcessManager};
use uuid::Uuid;

use crate::checks::{check_rule_coverage, check_scenario_names};
use crate::describe;
use crate::report::{Report, numbered};
use model::{Delivery, ExpectedEffect, Scenario, Specification};
use world::{Canonical, Effect, World, canonical_event};

/// What a passing workflow specification covered.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WorkflowSummary {
    pub scenarios: usize,
    pub rules: usize,
}

// The ids of the message every scenario delivers. Nothing a reaction decides may depend on them,
// so a specification never names them.
const DELIVERED_EVENT_ID: Uuid = Uuid::from_u128(0x0e7e_0000_0000_4000_8000_0000_0000_0001);
const CORRELATION_ID: Uuid = Uuid::from_u128(0x0c0a_0000_0000_4000_8000_0000_0000_0001);

/// Loads the workflow specification at `path` and runs every scenario against `P`.
///
/// Returns a summary when every scenario passes and the specification is complete, or a report
/// listing every problem found. All scenarios run even after one fails.
pub fn verify_process_manager<P: ProcessManager>(
    path: impl AsRef<Path>,
) -> Result<WorkflowSummary, Report> {
    let path = path.as_ref();
    let text = std::fs::read_to_string(path)
        .map_err(|error| Report::unreadable(path, format!("cannot read the file: {error}")))?;
    let specification: Specification = serde_json::from_str(&text)
        .map_err(|error| Report::unreadable(path, format!("not a valid specification: {error}")))?;

    let mut report = Report::new(path);
    check_process_manager::<P>(&specification, &mut report);
    check_scenario_names(
        specification
            .scenarios
            .iter()
            .map(|scenario| scenario.name.as_str()),
        &mut report,
    );
    check_rule_coverage(
        specification.rules.iter().map(|rule| rule.id.as_str()),
        specification
            .scenarios
            .iter()
            .map(|scenario| (scenario.name.as_str(), scenario.rule.as_str())),
        &mut report,
    );
    check_message_lists::<P>(&mut report);

    let mut covered = Coverage::default();
    for scenario in &specification.scenarios {
        match run_scenario::<P>(&specification, scenario) {
            Ok(exercised) => covered.record(exercised),
            Err(problems) => {
                for problem in problems {
                    report.scenario_failed(&scenario.name, problem);
                }
            }
        }
    }
    covered.check::<P>(&mut report);

    report.into_result(WorkflowSummary {
        scenarios: specification.scenarios.len(),
        rules: specification.rules.len(),
    })
}

fn check_process_manager<P: ProcessManager>(specification: &Specification, report: &mut Report) {
    if specification.process_manager != P::NAME {
        report.specification_problem(format!(
            "the file specifies '{}' but is being run against '{}'",
            specification.process_manager,
            P::NAME
        ));
    }
    let prefix = P::STREAM_PREFIX.as_str();
    if !prefix.starts_with("pm-") {
        report.specification_problem(format!(
            "STREAM_PREFIX '{prefix}' is outside the pm- family process-manager streams use"
        ));
    }
}

// The lists are written by hand beside the matches that use them, as an aggregate's are.
fn check_message_lists<P: ProcessManager>(report: &mut Report) {
    for event_type in <P::Message as Message>::EVENT_TYPES {
        if P::Message::current_version(event_type).is_none() {
            report.specification_problem(format!(
                "Message::EVENT_TYPES lists '{event_type}' but Message::current_version does not \
                 know it"
            ));
        }
    }
    for command_type in <P::Message as Message>::TIMEOUT_TYPES {
        if let Err(CodecError::UnknownCommandType { .. }) =
            P::Message::from_timeout(command_type, "{}")
        {
            report.specification_problem(format!(
                "Message::TIMEOUT_TYPES lists '{command_type}' but Message::from_timeout does not \
                 know it"
            ));
        }
    }
    for event_type in <P::Event as EventCodec>::EVENT_TYPES {
        if P::Event::current_version(event_type).is_none() {
            report.specification_problem(format!(
                "Event::EVENT_TYPES lists '{event_type}' but Event::current_version does not know \
                 it"
            ));
        }
    }
}

/// What one passing scenario exercised.
struct Exercised {
    delivered: &'static str,
    sent: Vec<&'static str>,
    scheduled: Vec<&'static str>,
    saved: Vec<&'static str>,
}

#[derive(Default)]
struct Coverage {
    delivered: BTreeSet<&'static str>,
    sent: BTreeSet<&'static str>,
    scheduled: BTreeSet<&'static str>,
    saved: BTreeSet<&'static str>,
}

impl Coverage {
    fn record(&mut self, exercised: Exercised) {
        self.delivered.insert(exercised.delivered);
        self.sent.extend(exercised.sent);
        self.scheduled.extend(exercised.scheduled);
        self.saved.extend(exercised.saved);
    }

    fn check<P: ProcessManager>(&self, report: &mut Report) {
        let messages = <P::Message as Message>::EVENT_TYPES
            .iter()
            .chain(<P::Message as Message>::TIMEOUT_TYPES);
        for message_type in messages {
            if !self.delivered.contains(message_type) {
                report.specification_problem(format!(
                    "no passing scenario delivers '{message_type}'"
                ));
            }
        }
        for command_type in <P::Message as Message>::TIMEOUT_TYPES {
            if !self.scheduled.contains(command_type) {
                report.specification_problem(format!(
                    "no passing scenario schedules '{command_type}'"
                ));
            }
        }
        for event_type in <P::Event as EventCodec>::EVENT_TYPES {
            if !self.saved.contains(event_type) {
                report.specification_problem(format!("no passing scenario saves '{event_type}'"));
            }
        }
        for command_type in P::SENDS {
            if !self.sent.contains(command_type) {
                report.specification_problem(format!("no passing scenario sends '{command_type}'"));
            }
        }
    }
}

fn run_scenario<P: ProcessManager>(
    specification: &Specification,
    scenario: &Scenario,
) -> Result<Exercised, Vec<String>> {
    let message = read_delivery::<P>(&scenario.when).map_err(|problem| vec![problem])?;
    let cause = Cause {
        event_id: DELIVERED_EVENT_ID,
        correlation_id: CORRELATION_ID,
        tenant: scenario.when.tenant.unwrap_or(TenantId::DEFAULT),
        occurred_utc: scenario
            .when
            .occurred_utc
            .unwrap_or(specification.defaults.occurred_utc),
    };
    let mut world = World::new(
        cause.tenant,
        &scenario.given,
        &scenario.outcomes,
        &scenario.minted,
    )?;

    let Some(outcome) = react::<P>(&message, &cause, &mut world) else {
        return Err(vec![
            "the reaction waited on something outside its port, which a specification cannot \
             answer"
                .to_owned(),
        ]);
    };

    let mut problems = Vec::new();
    if let Err(problem) = compare_effects::<P>(&scenario.then.effects, world.effects()) {
        problems.push(problem);
    }
    match (outcome, &scenario.then.error) {
        (Ok(()), None) => {}
        (Ok(()), Some(expected)) => problems.push(format!(
            "expected the reaction to fail with\n      {}\n    but it succeeded",
            expected.message
        )),
        (Err(error), None) => problems.push(format!("the reaction failed: {}", describe(&error))),
        (Err(error), Some(expected)) if error.to_string() != expected.message => {
            problems.push(format!(
                "the reaction failed with\n      {error}\n    but the specification says\n      {}",
                expected.message
            ));
        }
        (Err(_), Some(_)) => {}
    }
    problems.extend(world.leftovers());
    let exercised = exercised::<P>(&message, world.effects(), &mut problems);

    if problems.is_empty() {
        Ok(exercised)
    } else {
        Err(problems)
    }
}

fn read_delivery<P: ProcessManager>(delivery: &Delivery) -> Result<P::Message, String> {
    let data = delivery.data.get();
    let (named, message) = match (&delivery.event, &delivery.timeout) {
        (Some(event_type), None) => {
            if !<P::Message as Message>::EVENT_TYPES.contains(&event_type.as_str()) {
                return Err(format!(
                    "when: {} does not react to '{event_type}'",
                    P::NAME
                ));
            }
            let version = delivery
                .version
                .or_else(|| P::Message::current_version(event_type))
                .ok_or_else(|| format!("when: '{event_type}' has no current schema version"))?;
            (
                event_type,
                P::Message::from_event(event_type, version, data),
            )
        }
        (None, Some(command_type)) => {
            if !<P::Message as Message>::TIMEOUT_TYPES.contains(&command_type.as_str()) {
                return Err(format!(
                    "when: {} does not react to timeout '{command_type}'",
                    P::NAME
                ));
            }
            if delivery.version.is_some() {
                return Err("when: a timeout has no schema version".to_owned());
            }
            (command_type, P::Message::from_timeout(command_type, data))
        }
        (Some(_), Some(_)) => {
            return Err("when: names an event and a timeout; a delivery is one of them".to_owned());
        }
        (None, None) => return Err("when: names neither an event nor a timeout".to_owned()),
    };
    let message = message.map_err(|error| format!("when: {}", describe(&error)))?;
    if message.message_type() != named {
        return Err(format!(
            "when: '{named}' was read as '{}'",
            message.message_type()
        ));
    }
    Ok(message)
}

// The world answers every call at once, so one poll runs a reaction to its end. A reaction that
// is still pending waited on something the port does not provide: a timer, a socket, a lock.
fn react<P: ProcessManager>(
    message: &P::Message,
    cause: &Cause,
    world: &mut World<'_>,
) -> Option<Result<(), P::Error>> {
    let mut reaction = pin!(P::react(message, cause, world));
    match reaction
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
    {
        Poll::Ready(outcome) => Some(outcome),
        Poll::Pending => None,
    }
}

fn exercised<P: ProcessManager>(
    message: &P::Message,
    effects: &[Effect],
    problems: &mut Vec<String>,
) -> Exercised {
    let mut exercised = Exercised {
        delivered: message.message_type(),
        sent: Vec::new(),
        scheduled: Vec::new(),
        saved: Vec::new(),
    };
    for effect in effects {
        match effect {
            Effect::Send { command, .. } => {
                if !P::SENDS.contains(command) {
                    problems.push(format!("sends '{command}', which SENDS does not list"));
                }
                exercised.sent.push(command);
            }
            Effect::Schedule { command, .. } => {
                if !<P::Message as Message>::TIMEOUT_TYPES.contains(command) {
                    problems.push(format!(
                        "schedules '{command}', which Message::TIMEOUT_TYPES does not list"
                    ));
                }
                exercised.scheduled.push(command);
            }
            Effect::Cancel { .. } => {}
            Effect::Save { events } => {
                exercised
                    .saved
                    .extend(events.iter().map(|(event_type, _)| *event_type));
            }
        }
    }
    exercised
}

// Effects compare as one line each, the expected payloads first read through the codec that wrote
// the recorded ones. Equal lines mean equal effects stored as equal text.
fn compare_effects<P: ProcessManager>(
    expected: &[ExpectedEffect],
    recorded: &[Effect],
) -> Result<(), String> {
    let made: Vec<String> = recorded.iter().map(describe_effect).collect();
    let mut wanted = Vec::with_capacity(expected.len());
    for (index, effect) in expected.iter().enumerate() {
        wanted.push(
            describe_expected::<P>(effect, recorded.get(index))
                .map_err(|problem| format!("then.effects[{index}]: {problem}"))?,
        );
    }
    let Some(first) = (0..wanted.len().max(made.len())).find(|&i| wanted.get(i) != made.get(i))
    else {
        return Ok(());
    };
    Err(format!(
        "effects differ from [{first}]\n    expected\n{}\n    but the reaction made\n{}",
        numbered(&wanted),
        numbered(&made)
    ))
}

fn describe_effect(effect: &Effect) -> String {
    match effect {
        Effect::Send {
            command,
            key,
            payload,
            ..
        } => send_line(command, key, payload),
        Effect::Schedule {
            command,
            stream,
            step,
            fire_at,
            payload,
            ..
        } => schedule_line(command, stream, step, &fire_at.to_string(), payload),
        Effect::Cancel {
            stream,
            step,
            reason,
        } => cancel_line(stream, step, reason),
        Effect::Save { events } => save_line(events.iter().map(|(t, p)| (*t, p.as_str()))),
    }
}

fn describe_expected<P: ProcessManager>(
    expected: &ExpectedEffect,
    counterpart: Option<&Effect>,
) -> Result<String, String> {
    Ok(match expected {
        ExpectedEffect::Send(send) => {
            let canonical = match counterpart {
                Some(Effect::Send {
                    command, canonical, ..
                }) if *command == send.command => Some(*canonical),
                _ => None,
            };
            let payload = read_as(canonical, &send.command, send.data.get())?;
            send_line(&send.command, &send.key, &payload)
        }
        ExpectedEffect::Schedule(schedule) => {
            let canonical = match counterpart {
                Some(Effect::Schedule {
                    command, canonical, ..
                }) if *command == schedule.command => Some(*canonical),
                _ => None,
            };
            let payload = read_as(canonical, &schedule.command, schedule.data.get())?;
            schedule_line(
                &schedule.command,
                &schedule.stream,
                &schedule.step,
                &schedule.fire_at.to_string(),
                &payload,
            )
        }
        ExpectedEffect::Cancel(cancel) => cancel_line(&cancel.stream, &cancel.step, &cancel.reason),
        ExpectedEffect::Save(events) => {
            let mut payloads = Vec::with_capacity(events.len());
            for event in events {
                let payload = canonical_event::<P::Event>(&event.event_type, event.data.get())?;
                payloads.push((event.event_type.as_str(), payload));
            }
            save_line(payloads.iter().map(|(t, p)| (*t, p.as_str())))
        }
    })
}

// Without a recorded effect of the same type to borrow a codec from, the expected payload is shown
// as written. The lines differ in their type already, so the comparison fails either way.
fn read_as(canonical: Option<Canonical>, kind: &str, data: &str) -> Result<String, String> {
    match canonical {
        Some(canonical) => canonical(kind, data),
        None => serde_json::from_str::<serde_json::Value>(data)
            .map(|value| value.to_string())
            .map_err(|error| error.to_string()),
    }
}

fn send_line(command: &str, key: &str, payload: &str) -> String {
    format!("send {command} under {key}: {payload}")
}

fn schedule_line(command: &str, stream: &str, step: &str, fire_at: &str, payload: &str) -> String {
    format!("schedule {command} from {stream} at step {step} for {fire_at}: {payload}")
}

fn cancel_line(stream: &str, step: &str, reason: &str) -> String {
    format!("cancel what {stream} scheduled at step {step}: {reason}")
}

fn save_line<'a>(events: impl Iterator<Item = (&'a str, &'a str)>) -> String {
    let events: Vec<String> = events
        .map(|(event_type, payload)| format!("{event_type} {payload}"))
        .collect();
    format!("save {}", events.join(", "))
}
