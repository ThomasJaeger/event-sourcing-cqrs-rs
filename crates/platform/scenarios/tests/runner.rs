//! The specification runner's own tests. Each one breaks a correct specification in one place, or
//! wires one defect into a small aggregate, and checks that the runner names the problem. A runner
//! that passes a broken specification lets an agent's mistake through every gate after it.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use std::path::PathBuf;

use kernel::Aggregate;
use scenarios::{Report, Summary};
use serde_json::{Value, json};

use lamp::{
    CANNOT_APPLY_WHAT_IT_DECIDES, CHANGES_A_FIELD_WHEN_ENCODING, DROPS_A_FIELD_WHEN_ENCODING,
    ENCODES_A_COMMAND_IT_CANNOT_READ, LISTS_A_COMMAND_IT_CANNOT_READ,
    LISTS_AN_EVENT_IT_CANNOT_READ, Lamp, READS_A_COMMAND_AS_ANOTHER, READS_AN_EVENT_AS_ANOTHER,
    RECORDS_AN_UNLISTED_EVENT, RECORDS_THE_CHANNEL_IN_CAPITALS, SOUND,
};

const LAMP_ID: &str = "7d1c3b0e-5a2f-4c8e-9b61-2f0e4d8a1c37";

const INSTALL: &str = "installing a lamp records the channel it came through";
const INSTALL_TWICE: &str = "a lamp cannot be installed twice";
const SWITCH_ON_UNINSTALLED: &str = "a lamp that is not installed cannot be switched on";
const SWITCH_ON: &str = "switching on records the time of the decision";
const SWITCH_ON_TWICE: &str = "a lit lamp cannot be switched on again";
const SWITCH_OFF: &str = "switching off a lit lamp records the default time";
const SWITCH_ON_AGAIN: &str = "a lamp switched off can be switched on again";
const SWITCH_OFF_DARK: &str = "a dark lamp cannot be switched off";

// The specification every test starts from. It passes against the sound lamp, so each test's
// one change is the only thing wrong with it.
fn specification() -> Value {
    json!({
        "aggregate": "Lamp",
        "defaults": { "now": "2026-03-01T09:00:00Z", "source": "Api" },
        "invariants": [
            { "id": "installed_once", "rule": "A lamp is installed once." },
            { "id": "installed_before_use", "rule": "A lamp is switched only after it is installed." },
            { "id": "on_only_when_off", "rule": "Switching a lamp on needs it to be off." },
            { "id": "off_only_when_on", "rule": "Switching a lamp off needs it to be on." }
        ],
        "scenarios": [
            {
                "name": INSTALL,
                "given": [],
                "when": {
                    "command": "InstallLamp",
                    "data": { "lamp_id": LAMP_ID, "watts": 60 },
                    "source": "Workers"
                },
                "then": { "events": [{
                    "type": "LampInstalled",
                    "data": { "lamp_id": LAMP_ID, "watts": 60, "installed_through": "Workers" }
                }] }
            },
            {
                "name": INSTALL_TWICE,
                "invariant": "installed_once",
                "given": [installed()],
                "when": { "command": "InstallLamp", "data": { "lamp_id": LAMP_ID, "watts": 40 } },
                "then": { "rejected": {
                    "code": "already_installed",
                    "message": "The lamp is already installed."
                } }
            },
            {
                "name": SWITCH_ON_UNINSTALLED,
                "invariant": "installed_before_use",
                "given": [],
                "when": { "command": "SwitchOn", "data": { "lamp_id": LAMP_ID } },
                "then": { "rejected": { "code": "not_installed" } }
            },
            {
                "name": SWITCH_ON,
                "given": [installed()],
                "when": {
                    "command": "SwitchOn",
                    "data": { "lamp_id": LAMP_ID },
                    "now": "2026-03-01T09:30:00Z"
                },
                "then": { "events": [{
                    "type": "SwitchedOn",
                    "data": { "lamp_id": LAMP_ID, "at": "2026-03-01T09:30:00Z" }
                }] }
            },
            {
                "name": SWITCH_ON_TWICE,
                "invariant": "on_only_when_off",
                "given": [installed(), switched_on()],
                "when": { "command": "SwitchOn", "data": { "lamp_id": LAMP_ID } },
                "then": { "rejected": { "code": "already_on", "message": "The lamp is already on." } }
            },
            {
                "name": SWITCH_OFF,
                "given": [installed(), switched_on()],
                "when": { "command": "SwitchOff", "data": { "lamp_id": LAMP_ID } },
                "then": { "events": [{
                    "type": "SwitchedOff",
                    "data": { "lamp_id": LAMP_ID, "at": "2026-03-01T09:00:00Z" }
                }] }
            },
            {
                "name": SWITCH_ON_AGAIN,
                "given": [installed(), switched_on(), switched_off()],
                "when": { "command": "SwitchOn", "data": { "lamp_id": LAMP_ID } },
                "then": { "events": [{
                    "type": "SwitchedOn",
                    "data": { "lamp_id": LAMP_ID, "at": "2026-03-01T09:00:00Z" }
                }] }
            },
            {
                "name": SWITCH_OFF_DARK,
                "invariant": "off_only_when_on",
                "given": [installed()],
                "when": { "command": "SwitchOff", "data": { "lamp_id": LAMP_ID } },
                "then": { "rejected": { "code": "already_off", "message": "The lamp is already off." } }
            }
        ]
    })
}

fn installed() -> Value {
    json!({
        "type": "LampInstalled",
        "data": { "lamp_id": LAMP_ID, "watts": 60, "installed_through": "Api" }
    })
}

fn switched_on() -> Value {
    json!({ "type": "SwitchedOn", "data": { "lamp_id": LAMP_ID, "at": "2026-02-28T18:00:00Z" } })
}

fn switched_off() -> Value {
    json!({ "type": "SwitchedOff", "data": { "lamp_id": LAMP_ID, "at": "2026-02-28T23:00:00Z" } })
}

fn scenario<'a>(specification: &'a mut Value, name: &str) -> &'a mut Value {
    specification["scenarios"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|scenario| scenario["name"] == name)
        .unwrap_or_else(|| panic!("the specification has no scenario named '{name}'"))
}

// The runner reads files, the way a domain crate's test calls it. Each test writes its own file
// under Cargo's scratch directory for integration tests and removes it before asserting.
fn run<A: Aggregate>(file: &str, specification: &Value) -> Result<Summary, Report> {
    let path = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("{file}-{}.scenarios.json", std::process::id()));
    std::fs::write(&path, serde_json::to_vec_pretty(specification).unwrap()).unwrap();
    let result = scenarios::verify::<A>(&path);
    std::fs::remove_file(&path).unwrap();
    result
}

fn problems<A: Aggregate>(file: &str, specification: &Value) -> Vec<String> {
    match run::<A>(file, specification) {
        Ok(summary) => panic!("the runner passed a specification it should refuse: {summary:?}"),
        Err(report) => report.problems().to_vec(),
    }
}

#[track_caller]
fn assert_reported(problems: &[String], expected: &str) {
    assert!(
        problems.iter().any(|problem| problem.contains(expected)),
        "no problem contains\n  {expected}\nThe runner reported:\n  {}",
        problems.join("\n  ")
    );
}

#[test]
fn a_complete_specification_passes_and_counts_what_it_covers() {
    let summary = run::<Lamp<SOUND>>("complete", &specification())
        .unwrap_or_else(|report| panic!("{report}"));

    assert_eq!(
        summary,
        Summary {
            scenarios: 8,
            invariants: 4
        }
    );
}

// The specification itself

#[test]
fn a_file_written_for_another_aggregate_is_refused() {
    let mut specification = specification();
    specification["aggregate"] = json!("Kettle");

    assert_eq!(
        problems::<Lamp<SOUND>>("another-aggregate", &specification),
        ["the file specifies 'Kettle' but is being run against 'Lamp'"]
    );
}

#[test]
fn a_scenario_name_used_twice_is_reported() {
    let mut specification = specification();
    scenario(&mut specification, SWITCH_OFF_DARK)["name"] = json!(INSTALL_TWICE);

    assert_eq!(
        problems::<Lamp<SOUND>>("name-twice", &specification),
        [format!("scenario name '{INSTALL_TWICE}' is used twice")]
    );
}

#[test]
fn an_invariant_declared_twice_is_reported() {
    let mut specification = specification();
    specification["invariants"]
        .as_array_mut()
        .unwrap()
        .push(json!({ "id": "installed_once", "rule": "A lamp is installed only once." }));

    assert_eq!(
        problems::<Lamp<SOUND>>("invariant-twice", &specification),
        ["invariant 'installed_once' is declared twice"]
    );
}

#[test]
fn a_rejection_that_names_no_invariant_is_reported() {
    let mut specification = specification();
    scenario(&mut specification, INSTALL_TWICE)
        .as_object_mut()
        .unwrap()
        .remove("invariant");

    assert_eq!(
        problems::<Lamp<SOUND>>("no-invariant", &specification),
        [
            format!("scenario '{INSTALL_TWICE}': is a rejection but names no invariant"),
            "invariant 'installed_once' has no rejecting scenario pinning it".to_owned(),
        ]
    );
}

#[test]
fn a_rejection_that_names_an_undeclared_invariant_is_reported() {
    let mut specification = specification();
    scenario(&mut specification, INSTALL_TWICE)["invariant"] = json!("installed_twice");

    assert_eq!(
        problems::<Lamp<SOUND>>("undeclared-invariant", &specification),
        [
            format!(
                "scenario '{INSTALL_TWICE}': names invariant 'installed_twice', which the file \
                 does not declare"
            ),
            "invariant 'installed_once' has no rejecting scenario pinning it".to_owned(),
        ]
    );
}

#[test]
fn an_acceptance_that_names_an_invariant_is_reported() {
    let mut specification = specification();
    scenario(&mut specification, INSTALL)["invariant"] = json!("installed_once");

    assert_eq!(
        problems::<Lamp<SOUND>>("accepting-invariant", &specification),
        [format!(
            "scenario '{INSTALL}': accepts the command but names invariant 'installed_once'; \
             only rejections pin one"
        )]
    );
}

#[test]
fn an_invariant_no_rejection_pins_is_reported() {
    let mut specification = specification();
    specification["invariants"]
        .as_array_mut()
        .unwrap()
        .push(json!({ "id": "bulb_fits", "rule": "A lamp takes only bulbs that fit its socket." }));

    assert_eq!(
        problems::<Lamp<SOUND>>("unpinned-invariant", &specification),
        ["invariant 'bulb_fits' has no rejecting scenario pinning it"]
    );
}

#[test]
fn a_command_never_shown_succeeding_and_an_event_never_recorded_are_reported() {
    let mut specification = specification();
    specification["scenarios"]
        .as_array_mut()
        .unwrap()
        .retain(|scenario| scenario["name"] != SWITCH_OFF);

    assert_eq!(
        problems::<Lamp<SOUND>>("uncovered", &specification),
        [
            "no passing scenario shows 'SwitchOff' succeeding",
            "no passing scenario records 'SwitchedOff'",
        ]
    );
}

#[test]
fn a_misspelled_key_makes_the_file_unreadable() {
    let mut specification = specification();
    let then = scenario(&mut specification, INSTALL)
        .as_object_mut()
        .unwrap()
        .remove("then")
        .unwrap();
    scenario(&mut specification, INSTALL)["thne"] = then;

    let problems = problems::<Lamp<SOUND>>("misspelled", &specification);

    assert_eq!(problems.len(), 1, "{problems:#?}");
    assert_reported(&problems, "not a valid specification: unknown field `thne`");
}

#[test]
fn a_missing_file_is_reported() {
    let path = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join("missing.scenarios.json");

    let report = scenarios::verify::<Lamp<SOUND>>(&path).unwrap_err();

    assert_eq!(report.problems().len(), 1, "{report}");
    assert_reported(report.problems(), "cannot read the file");
}

// Outcomes

#[test]
fn a_scenario_whose_events_differ_is_reported_and_covers_nothing() {
    let mut specification = specification();
    scenario(&mut specification, SWITCH_OFF)["then"]["events"][0]["data"]["at"] =
        json!("2026-03-01T09:00:01Z");

    let problems = problems::<Lamp<SOUND>>("events-differ", &specification);

    assert_eq!(problems.len(), 3, "{problems:#?}");
    assert!(
        problems[0].starts_with(&format!("scenario '{SWITCH_OFF}': expected events")),
        "{problems:#?}"
    );
    assert!(problems[0].contains("but recorded"), "{problems:#?}");
    assert_eq!(
        problems[1..],
        [
            "no passing scenario shows 'SwitchOff' succeeding",
            "no passing scenario records 'SwitchedOff'",
        ]
    );
}

#[test]
fn an_expected_acceptance_that_is_rejected_is_reported_with_the_code() {
    let mut specification = specification();
    scenario(&mut specification, SWITCH_ON)["given"] = json!([]);

    assert_eq!(
        problems::<Lamp<SOUND>>("rejected-instead", &specification),
        [format!(
            "scenario '{SWITCH_ON}': expected events, but SwitchOn was rejected with \
             not_installed: The lamp is not installed."
        )]
    );
}

#[test]
fn an_expected_rejection_that_is_accepted_is_reported_with_what_was_recorded() {
    let mut specification = specification();
    scenario(&mut specification, SWITCH_OFF_DARK)["given"]
        .as_array_mut()
        .unwrap()
        .push(switched_on());

    let problems = problems::<Lamp<SOUND>>("accepted-instead", &specification);

    assert_eq!(problems.len(), 1, "{problems:#?}");
    assert_reported(
        &problems,
        &format!(
            "scenario '{SWITCH_OFF_DARK}': expected rejection already_off, but SwitchOff \
             recorded [SwitchedOff("
        ),
    );
}

#[test]
fn a_rejection_with_another_code_is_reported() {
    let mut specification = specification();
    scenario(&mut specification, SWITCH_ON_TWICE)["then"]["rejected"] =
        json!({ "code": "already_off" });

    assert_eq!(
        problems::<Lamp<SOUND>>("other-code", &specification),
        [format!(
            "scenario '{SWITCH_ON_TWICE}': expected rejection already_off, but got already_on: \
             The lamp is already on."
        )]
    );
}

#[test]
fn a_rejection_with_another_message_is_reported() {
    let mut specification = specification();
    scenario(&mut specification, INSTALL_TWICE)["then"]["rejected"]["message"] =
        json!("Lamp installed already.");

    assert_eq!(
        problems::<Lamp<SOUND>>("other-message", &specification),
        [format!(
            "scenario '{INSTALL_TWICE}': rejection already_installed has message\n      The lamp \
             is already installed.\n    but the specification says\n      Lamp installed already."
        )]
    );
}

#[test]
fn every_failing_scenario_is_reported_in_one_run() {
    let mut specification = specification();
    scenario(&mut specification, SWITCH_ON)["then"]["events"][0]["data"]["at"] =
        json!("2026-03-01T09:31:00Z");
    scenario(&mut specification, SWITCH_OFF_DARK)["then"]["rejected"]["code"] = json!("already_on");

    let problems = problems::<Lamp<SOUND>>("two-failures", &specification);

    assert_eq!(problems.len(), 2, "{problems:#?}");
    assert!(problems[0].starts_with(&format!("scenario '{SWITCH_ON}': ")));
    assert!(problems[1].starts_with(&format!("scenario '{SWITCH_OFF_DARK}': ")));
}

// Given and when

#[test]
fn a_given_event_the_aggregate_does_not_know_is_reported_by_position() {
    let mut specification = specification();
    scenario(&mut specification, INSTALL_TWICE)["given"][0]["type"] = json!("LampExploded");

    assert_eq!(
        problems::<Lamp<SOUND>>("unknown-given", &specification),
        [format!(
            "scenario '{INSTALL_TWICE}': given[0]: 'LampExploded' is not an event of Lamp"
        )]
    );
}

#[test]
fn a_given_event_at_a_version_the_codec_cannot_read_is_reported() {
    let mut specification = specification();
    scenario(&mut specification, INSTALL_TWICE)["given"][0]["version"] = json!(9);

    assert_eq!(
        problems::<Lamp<SOUND>>("unknown-version", &specification),
        [format!(
            "scenario '{INSTALL_TWICE}': given[0]: event type 'LampInstalled' has no schema \
             version 9"
        )]
    );
}

#[test]
fn a_malformed_given_event_is_reported_by_position() {
    let mut specification = specification();
    scenario(&mut specification, INSTALL_TWICE)["given"][0]["data"]
        .as_object_mut()
        .unwrap()
        .remove("watts");

    let problems = problems::<Lamp<SOUND>>("malformed-given", &specification);

    assert_eq!(problems.len(), 1, "{problems:#?}");
    assert_reported(
        &problems,
        &format!(
            "scenario '{INSTALL_TWICE}': given[0]: stored 'LampInstalled' at version 1 does not \
             match its shape: missing field `watts`"
        ),
    );
}

#[test]
fn a_given_history_the_aggregate_cannot_replay_is_reported() {
    let mut specification = specification();
    scenario(&mut specification, SWITCH_OFF_DARK)["given"] = json!([switched_on()]);

    assert_eq!(
        problems::<Lamp<SOUND>>("unreplayable", &specification),
        [format!(
            "scenario '{SWITCH_OFF_DARK}': given[0]: Lamp cannot apply SwitchedOn: the lamp is \
             not installed"
        )]
    );
}

#[test]
fn an_unknown_command_is_reported() {
    let mut specification = specification();
    scenario(&mut specification, SWITCH_OFF_DARK)["when"]["command"] = json!("SmashLamp");

    assert_eq!(
        problems::<Lamp<SOUND>>("unknown-command", &specification),
        [format!(
            "scenario '{SWITCH_OFF_DARK}': when: unknown command type 'SmashLamp'"
        )]
    );
}

#[test]
fn a_malformed_command_is_reported() {
    let mut specification = specification();
    scenario(&mut specification, SWITCH_OFF_DARK)["when"]["data"] = json!({});

    let problems = problems::<Lamp<SOUND>>("malformed-command", &specification);

    assert_eq!(problems.len(), 1, "{problems:#?}");
    assert_reported(
        &problems,
        &format!(
            "scenario '{SWITCH_OFF_DARK}': when: command 'SwitchOff' does not match its shape: \
             missing field `lamp_id`"
        ),
    );
}

#[test]
fn an_expected_event_the_aggregate_does_not_know_is_reported() {
    let mut specification = specification();
    scenario(&mut specification, SWITCH_ON)["then"]["events"][0]["type"] = json!("LampExploded");

    assert_eq!(
        problems::<Lamp<SOUND>>("unknown-expected", &specification),
        [format!(
            "scenario '{SWITCH_ON}': then.events[0]: 'LampExploded' is not an event of Lamp"
        )]
    );
}

// Defects in the aggregate's codec and state, caught by an otherwise passing specification

#[test]
fn an_event_list_naming_an_event_the_codec_cannot_read_is_reported() {
    assert_eq!(
        problems::<Lamp<LISTS_AN_EVENT_IT_CANNOT_READ>>("listed-event", &specification()),
        [
            "EVENT_TYPES lists 'LampDimmed' but current_version does not know it",
            "no passing scenario records 'LampDimmed'",
        ]
    );
}

#[test]
fn a_command_list_naming_a_command_the_codec_cannot_read_is_reported() {
    assert_eq!(
        problems::<Lamp<LISTS_A_COMMAND_IT_CANNOT_READ>>("listed-command", &specification()),
        [
            "COMMAND_TYPES lists 'DimLamp' but decode does not know it",
            "no passing scenario shows 'DimLamp' succeeding",
        ]
    );
}

#[test]
fn recording_an_event_the_list_leaves_out_is_reported() {
    assert_eq!(
        problems::<Lamp<RECORDS_AN_UNLISTED_EVENT>>("unlisted-event", &specification()),
        [
            format!(
                "scenario '{SWITCH_OFF}': records 'SwitchedOff', which EVENT_TYPES does not list"
            ),
            "no passing scenario shows 'SwitchOff' succeeding".to_owned(),
        ]
    );
}

#[test]
fn a_command_read_as_another_command_is_reported() {
    let problems =
        problems::<Lamp<READS_A_COMMAND_AS_ANOTHER>>("misread-command", &specification());

    assert_reported(
        &problems,
        &format!("scenario '{SWITCH_OFF}': when: 'SwitchOff' decoded as a SwitchOn command"),
    );
}

#[test]
fn a_stored_event_read_as_another_event_is_reported() {
    let problems = problems::<Lamp<READS_AN_EVENT_AS_ANOTHER>>("misread-event", &specification());

    assert_reported(
        &problems,
        &format!(
            "scenario '{SWITCH_ON_AGAIN}': given[2]: 'SwitchedOff' decoded as a SwitchedOn event"
        ),
    );
}

#[test]
fn an_event_that_does_not_decode_from_its_own_encoding_is_reported() {
    let problems =
        problems::<Lamp<DROPS_A_FIELD_WHEN_ENCODING>>("lossy-encoding", &specification());

    assert_eq!(problems.len(), 3, "{problems:#?}");
    assert_reported(
        &problems,
        &format!(
            "scenario '{INSTALL}': LampInstalled does not decode from its own encoding: stored \
             'LampInstalled' at version 1 does not match its shape: missing field `watts`"
        ),
    );
}

#[test]
fn an_event_that_changes_in_a_round_trip_is_reported() {
    let problems =
        problems::<Lamp<CHANGES_A_FIELD_WHEN_ENCODING>>("changing-encoding", &specification());

    assert_eq!(problems.len(), 3, "{problems:#?}");
    assert_reported(
        &problems,
        &format!("scenario '{INSTALL}': LampInstalled changes in a round trip"),
    );
}

#[test]
fn an_event_equal_to_the_specification_but_stored_differently_is_reported() {
    let problems =
        problems::<Lamp<RECORDS_THE_CHANNEL_IN_CAPITALS>>("stored-differently", &specification());

    assert_eq!(
        problems,
        [
            format!(
                "scenario '{INSTALL}': then.events[0]: the recorded LampInstalled equals the \
                 specification's but would be stored differently\n      \
                 {{\"lamp_id\":\"{LAMP_ID}\",\"watts\":60,\"installed_through\":\"WORKERS\"}}\n    \
                 where the specification stores\n      \
                 {{\"lamp_id\":\"{LAMP_ID}\",\"watts\":60,\"installed_through\":\"Workers\"}}"
            ),
            "no passing scenario shows 'InstallLamp' succeeding".to_owned(),
            "no passing scenario records 'LampInstalled'".to_owned(),
        ]
    );
}

#[test]
fn a_command_that_does_not_come_back_from_its_own_encoding_is_reported() {
    let problems =
        problems::<Lamp<ENCODES_A_COMMAND_IT_CANNOT_READ>>("unreadable-command", &specification());

    assert_reported(
        &problems,
        &format!(
            "scenario '{INSTALL}': when: InstallLamp does not decode from its own encoding: \
             command 'InstallLamp' does not match its shape: missing field `watts`"
        ),
    );
}

#[test]
fn a_decided_event_the_state_cannot_apply_is_reported() {
    let problems = problems::<Lamp<CANNOT_APPLY_WHAT_IT_DECIDES>>("unappliable", &specification());

    assert_reported(
        &problems,
        &format!(
            "scenario '{SWITCH_OFF}': a decided event does not apply to the state that decided \
             it: Lamp cannot apply SwitchedOff"
        ),
    );
}

/// A lamp, small enough to read at a glance, with one defect switched in by its const parameter.
mod lamp {
    use kernel::codec::{decode_command, decode_payload, encode_command, encode_payload};
    use kernel::{
        Aggregate, CodecError, Command, CommandBody, DecisionContext, DomainError, EventCodec,
        EventPayload, StreamPrefix, Timestamp, UnexpectedEvent,
    };
    use serde::{Deserialize, Serialize};
    use uuid::Uuid;

    pub(super) const SOUND: u8 = 0;
    pub(super) const LISTS_AN_EVENT_IT_CANNOT_READ: u8 = 1;
    pub(super) const LISTS_A_COMMAND_IT_CANNOT_READ: u8 = 2;
    pub(super) const RECORDS_AN_UNLISTED_EVENT: u8 = 3;
    pub(super) const READS_A_COMMAND_AS_ANOTHER: u8 = 4;
    pub(super) const READS_AN_EVENT_AS_ANOTHER: u8 = 5;
    pub(super) const DROPS_A_FIELD_WHEN_ENCODING: u8 = 6;
    pub(super) const CHANGES_A_FIELD_WHEN_ENCODING: u8 = 7;
    pub(super) const CANNOT_APPLY_WHAT_IT_DECIDES: u8 = 8;
    pub(super) const RECORDS_THE_CHANNEL_IN_CAPITALS: u8 = 9;
    pub(super) const ENCODES_A_COMMAND_IT_CANNOT_READ: u8 = 10;

    #[derive(Default)]
    pub(super) struct Lamp<const DEFECT: u8> {
        installed: bool,
        lit: bool,
    }

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    pub(super) struct InstallLamp {
        lamp_id: Uuid,
        watts: u16,
    }

    // The shape a defective encoder writes: the same command with a field left out.
    #[derive(Serialize)]
    struct InstallLampWithoutWatts {
        lamp_id: Uuid,
    }

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    pub(super) struct Switch {
        lamp_id: Uuid,
    }

    #[derive(Debug, PartialEq)]
    pub(super) enum LampCommand<const DEFECT: u8> {
        InstallLamp(InstallLamp),
        SwitchOn(Switch),
        SwitchOff(Switch),
    }

    impl<const DEFECT: u8> Command for LampCommand<DEFECT> {
        const TYPE_NAMESPACE: &'static str = "Lighting.Commands";

        const COMMAND_TYPES: &'static [&'static str] = match DEFECT {
            LISTS_A_COMMAND_IT_CANNOT_READ => &["InstallLamp", "SwitchOn", "SwitchOff", "DimLamp"],
            _ => &["InstallLamp", "SwitchOn", "SwitchOff"],
        };

        fn command_type(&self) -> &'static str {
            match self {
                Self::InstallLamp(_) => "InstallLamp",
                Self::SwitchOn(_) => "SwitchOn",
                Self::SwitchOff(_) => "SwitchOff",
            }
        }

        fn aggregate_id(&self) -> Uuid {
            match self {
                Self::InstallLamp(install) => install.lamp_id,
                Self::SwitchOn(switch) | Self::SwitchOff(switch) => switch.lamp_id,
            }
        }

        fn decode(command_type: &str, payload: impl CommandBody) -> Result<Self, CodecError> {
            match command_type {
                "InstallLamp" => decode_command(command_type, payload).map(Self::InstallLamp),
                "SwitchOn" => decode_command(command_type, payload).map(Self::SwitchOn),
                "SwitchOff" if DEFECT == READS_A_COMMAND_AS_ANOTHER => {
                    decode_command(command_type, payload).map(Self::SwitchOn)
                }
                "SwitchOff" => decode_command(command_type, payload).map(Self::SwitchOff),
                _ => Err(CodecError::UnknownCommandType {
                    command_type: command_type.to_owned(),
                }),
            }
        }

        fn encode(&self) -> Result<String, CodecError> {
            match self {
                Self::InstallLamp(install) if DEFECT == ENCODES_A_COMMAND_IT_CANNOT_READ => {
                    let shortened = InstallLampWithoutWatts {
                        lamp_id: install.lamp_id,
                    };
                    encode_command("InstallLamp", &shortened)
                }
                Self::InstallLamp(install) => encode_command("InstallLamp", install),
                Self::SwitchOn(switch) => encode_command("SwitchOn", switch),
                Self::SwitchOff(switch) => encode_command("SwitchOff", switch),
            }
        }
    }

    /// The channel a lamp was installed through. Two spellings that differ only in letter case
    /// are one channel, but each is stored as written. Its equality is looser than its stored
    /// form, the way Money's 12.5 and 12.50 are one amount stored two ways.
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(transparent)]
    pub(super) struct Channel(String);

    impl PartialEq for Channel {
        fn eq(&self, other: &Self) -> bool {
            self.0.eq_ignore_ascii_case(&other.0)
        }
    }

    impl Eq for Channel {}

    #[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
    pub(super) struct LampInstalled {
        lamp_id: Uuid,
        watts: u16,
        installed_through: Channel,
    }

    impl EventPayload for LampInstalled {
        const EVENT_TYPE: &'static str = "LampInstalled";
        const VERSION: u16 = 1;
    }

    // The shape a defective encoder writes: the same event with a field left out.
    #[derive(Serialize, Deserialize)]
    struct LampInstalledWithoutWatts {
        lamp_id: Uuid,
        installed_through: Channel,
    }

    impl EventPayload for LampInstalledWithoutWatts {
        const EVENT_TYPE: &'static str = LampInstalled::EVENT_TYPE;
        const VERSION: u16 = LampInstalled::VERSION;
    }

    #[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
    pub(super) struct SwitchedOn {
        lamp_id: Uuid,
        at: Timestamp,
    }

    impl EventPayload for SwitchedOn {
        const EVENT_TYPE: &'static str = "SwitchedOn";
        const VERSION: u16 = 1;
    }

    #[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
    pub(super) struct SwitchedOff {
        lamp_id: Uuid,
        at: Timestamp,
    }

    impl EventPayload for SwitchedOff {
        const EVENT_TYPE: &'static str = "SwitchedOff";
        const VERSION: u16 = 1;
    }

    #[derive(Clone, Debug, PartialEq, Eq)]
    pub(super) enum LampEvent<const DEFECT: u8> {
        LampInstalled(LampInstalled),
        SwitchedOn(SwitchedOn),
        SwitchedOff(SwitchedOff),
    }

    impl<const DEFECT: u8> EventCodec for LampEvent<DEFECT> {
        const EVENT_TYPES: &'static [&'static str] = match DEFECT {
            LISTS_AN_EVENT_IT_CANNOT_READ => &[
                LampInstalled::EVENT_TYPE,
                SwitchedOn::EVENT_TYPE,
                SwitchedOff::EVENT_TYPE,
                "LampDimmed",
            ],
            RECORDS_AN_UNLISTED_EVENT => &[LampInstalled::EVENT_TYPE, SwitchedOn::EVENT_TYPE],
            _ => &[
                LampInstalled::EVENT_TYPE,
                SwitchedOn::EVENT_TYPE,
                SwitchedOff::EVENT_TYPE,
            ],
        };

        fn event_type(&self) -> &'static str {
            match self {
                Self::LampInstalled(_) => LampInstalled::EVENT_TYPE,
                Self::SwitchedOn(_) => SwitchedOn::EVENT_TYPE,
                Self::SwitchedOff(_) => SwitchedOff::EVENT_TYPE,
            }
        }

        fn event_version(&self) -> u16 {
            match self {
                Self::LampInstalled(_) => LampInstalled::VERSION,
                Self::SwitchedOn(_) => SwitchedOn::VERSION,
                Self::SwitchedOff(_) => SwitchedOff::VERSION,
            }
        }

        fn encode(&self) -> Result<String, CodecError> {
            match self {
                Self::LampInstalled(installed) => match DEFECT {
                    DROPS_A_FIELD_WHEN_ENCODING => encode_payload(&LampInstalledWithoutWatts {
                        lamp_id: installed.lamp_id,
                        installed_through: installed.installed_through.clone(),
                    }),
                    CHANGES_A_FIELD_WHEN_ENCODING => encode_payload(&LampInstalled {
                        watts: installed.watts.saturating_mul(2),
                        ..installed.clone()
                    }),
                    _ => encode_payload(installed),
                },
                Self::SwitchedOn(switched) => encode_payload(switched),
                Self::SwitchedOff(switched) => encode_payload(switched),
            }
        }

        fn decode(event_type: &str, version: u16, payload: &str) -> Result<Self, CodecError> {
            let event = match (event_type, version) {
                (LampInstalled::EVENT_TYPE, LampInstalled::VERSION) => {
                    Self::LampInstalled(decode_payload(event_type, version, payload)?)
                }
                (SwitchedOn::EVENT_TYPE, SwitchedOn::VERSION) => {
                    Self::SwitchedOn(decode_payload(event_type, version, payload)?)
                }
                (SwitchedOff::EVENT_TYPE, SwitchedOff::VERSION)
                    if DEFECT == READS_AN_EVENT_AS_ANOTHER =>
                {
                    Self::SwitchedOn(decode_payload(event_type, version, payload)?)
                }
                (SwitchedOff::EVENT_TYPE, SwitchedOff::VERSION) => {
                    Self::SwitchedOff(decode_payload(event_type, version, payload)?)
                }
                _ if Self::current_version(event_type).is_some() => {
                    return Err(CodecError::UnknownSchemaVersion {
                        event_type: event_type.to_owned(),
                        version,
                    });
                }
                _ => {
                    return Err(CodecError::UnknownEventType {
                        event_type: event_type.to_owned(),
                    });
                }
            };
            Ok(event)
        }

        fn current_version(event_type: &str) -> Option<u16> {
            match event_type {
                LampInstalled::EVENT_TYPE => Some(LampInstalled::VERSION),
                SwitchedOn::EVENT_TYPE => Some(SwitchedOn::VERSION),
                SwitchedOff::EVENT_TYPE => Some(SwitchedOff::VERSION),
                _ => None,
            }
        }
    }

    #[derive(Debug, thiserror::Error)]
    pub(super) enum LampError {
        #[error("The lamp is already installed.")]
        AlreadyInstalled,
        #[error("The lamp is not installed.")]
        NotInstalled,
        #[error("The lamp is already on.")]
        AlreadyOn,
        #[error("The lamp is already off.")]
        AlreadyOff,
    }

    impl DomainError for LampError {
        fn code(&self) -> &'static str {
            match self {
                Self::AlreadyInstalled => "already_installed",
                Self::NotInstalled => "not_installed",
                Self::AlreadyOn => "already_on",
                Self::AlreadyOff => "already_off",
            }
        }
    }

    impl<const DEFECT: u8> Aggregate for Lamp<DEFECT> {
        const NAME: &'static str = "Lamp";
        const STREAM_PREFIX: StreamPrefix = StreamPrefix::aggregate("lamp");

        type Command = LampCommand<DEFECT>;
        type Event = LampEvent<DEFECT>;
        type Error = LampError;

        fn decide(
            &self,
            command: &Self::Command,
            context: &DecisionContext,
        ) -> Result<Vec<Self::Event>, LampError> {
            let event = match command {
                LampCommand::InstallLamp(install) => {
                    if self.installed {
                        return Err(LampError::AlreadyInstalled);
                    }
                    LampEvent::LampInstalled(LampInstalled {
                        lamp_id: install.lamp_id,
                        watts: install.watts,
                        installed_through: Channel(match DEFECT {
                            RECORDS_THE_CHANNEL_IN_CAPITALS => context.source.to_uppercase(),
                            _ => context.source.clone(),
                        }),
                    })
                }
                LampCommand::SwitchOn(switch) => {
                    self.require_installed()?;
                    if self.lit {
                        return Err(LampError::AlreadyOn);
                    }
                    LampEvent::SwitchedOn(SwitchedOn {
                        lamp_id: switch.lamp_id,
                        at: context.now,
                    })
                }
                LampCommand::SwitchOff(switch) => {
                    self.require_installed()?;
                    if !self.lit {
                        return Err(LampError::AlreadyOff);
                    }
                    LampEvent::SwitchedOff(SwitchedOff {
                        lamp_id: switch.lamp_id,
                        at: context.now,
                    })
                }
            };
            Ok(vec![event])
        }

        fn evolve(&mut self, event: &Self::Event) -> Result<(), UnexpectedEvent> {
            match event {
                LampEvent::LampInstalled(_) if self.installed => {
                    Err(unexpected(event, "the lamp is already installed"))
                }
                LampEvent::LampInstalled(_) => {
                    self.installed = true;
                    Ok(())
                }
                _ if !self.installed => Err(unexpected(event, "the lamp is not installed")),
                LampEvent::SwitchedOff(_) if DEFECT == CANNOT_APPLY_WHAT_IT_DECIDES => {
                    Err(unexpected(event, "this lamp has no way to switch off"))
                }
                LampEvent::SwitchedOn(_) => {
                    self.lit = true;
                    Ok(())
                }
                LampEvent::SwitchedOff(_) => {
                    self.lit = false;
                    Ok(())
                }
            }
        }
    }

    impl<const DEFECT: u8> Lamp<DEFECT> {
        fn require_installed(&self) -> Result<(), LampError> {
            if self.installed {
                Ok(())
            } else {
                Err(LampError::NotInstalled)
            }
        }
    }

    fn unexpected<const DEFECT: u8>(
        event: &LampEvent<DEFECT>,
        reason: &'static str,
    ) -> UnexpectedEvent {
        UnexpectedEvent {
            aggregate: "Lamp",
            event_type: event.event_type(),
            reason,
        }
    }
}
