//! The workflow runner's own tests. Each one breaks a correct workflow specification in one place,
//! or wires one defect into a small process manager, and checks that the runner names the
//! problem. A runner that passes a broken specification lets an agent's mistake through every
//! gate after it.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use std::path::PathBuf;

use process_manager::ProcessManager;
use scenarios::{Report, WorkflowSummary};
use serde_json::{Value, json};

use night_light::{
    CANCELS_ANOTHER_STEP, IGNORES_A_REFUSAL, LEAVES_A_COMMAND_OFF_ITS_LIST,
    LEAVES_A_TIMEOUT_OFF_ITS_LIST, LISTS_A_SAVE_IT_CANNOT_READ, LISTS_A_TIMEOUT_IT_CANNOT_READ,
    LISTS_AN_EVENT_IT_CANNOT_READ, MINTS_AN_EXTRA_ID, NightLight, OUTSIDE_THE_PM_FAMILY,
    READS_AN_EVENT_AS_ANOTHER, SAVES_A_STALE_COPY, SAVES_AN_EVENT_IT_CANNOT_READ,
    SAVES_AN_UNLISTED_EVENT, SCHEDULES_LATE, SCHEDULES_UNDER_A_BLANK_STEP, SENDS_BEFORE_SAVING,
    SENDS_UNDER_THE_STEP_KEY, SOUND, WAITS_ON_THE_OUTSIDE_WORLD,
};

const SENSOR_ID: &str = "5c0f3b2e-8d14-4a7c-9e26-1b7d4f0a3c58";
const LAMP_ID: &str = "7d1c3b0e-5a2f-4c8e-9b61-2f0e4d8a1c37";
const REQUEST_ID: &str = "9a4e2c71-3b5d-4f08-8c16-e2d7a0b95f34";
const PORCH_LAMP_ID: &str = "2e8b5d14-6f3a-4c97-b0e5-8a1d7c4f2b63";
const TENANT: &str = "3c9e5a71-0d2f-4b86-9e13-a7c4f2d8b650";

const WORKFLOW: &str = "pm-night-light:5c0f3b2e8d144a7c9e261b7d4f0a3c58";
const LAMP: &str = "lamp:7d1c3b0e5a2f4c8e9b612f0e4d8a1c37";
const TENANT_WORKFLOW: &str =
    "pm-night-light:3c9e5a710d2f4b869e13a7c4f2d8b650:5c0f3b2e8d144a7c9e261b7d4f0a3c58";
const TENANT_LAMP: &str = "lamp:3c9e5a710d2f4b869e13a7c4f2d8b650:7d1c3b0e5a2f4c8e9b612f0e4d8a1c37";

const FIRST_MOTION: &str = "the first motion in a room switches its lamp on and waits ten minutes";
const MORE_MOTION: &str = "more motion waits ten minutes from then instead";
const NO_LAMP: &str = "motion in a room no lamp lights fails the night light";
const FAILED: &str = "a failed night light ignores motion";
const REFUSED: &str = "a lamp that refuses to switch on fails the night light";
const CONFLICT: &str = "a conflict on the lamp leaves the motion to be delivered again";
const UNANSWERED: &str =
    "a lamp controller that never answers leaves the motion to be delivered again";
const NOT_INSTALLED: &str = "a lamp the room names but nobody installed is an error";
const OTHER_TENANT: &str = "a night light for another tenant works on that tenant's streams";
const QUIET: &str = "ten quiet minutes switch the lamp off";
const QUIET_REFUSED: &str =
    "a lamp that refuses to switch off leaves the timeout to be delivered again";
const QUIET_UNKNOWN: &str = "a timeout for a sensor no night light watches is an error";
const QUIET_FAILED: &str = "a timeout for a failed night light changes nothing";

// The specification every test starts from. It passes against the sound night light, so each
// test's one change is the only thing wrong with it.
fn specification() -> Value {
    json!({
        "process_manager": "NightLight",
        "defaults": { "occurred_utc": "2026-03-01T21:00:00Z" },
        "rules": [
            { "id": "light_on_motion", "rule": "Motion in a room switches on the lamp that lights it until ten minutes pass without motion." },
            { "id": "no_lamp_no_light", "rule": "Motion in a room no lamp lights fails the night light for good." },
            { "id": "refused_switch_fails", "rule": "A lamp that refuses to switch on fails the night light." },
            { "id": "off_after_quiet", "rule": "Ten quiet minutes switch the lamp off." }
        ],
        "scenarios": [
            {
                "name": FIRST_MOTION,
                "rule": "light_on_motion",
                "given": { "streams": [lamp_installed(LAMP)], "lookups": hall_lit() },
                "when": motion(),
                "then": { "effects": [
                    { "save": [started()] },
                    switch_on(WORKFLOW),
                    cancel_switch_off(WORKFLOW),
                    schedule_switch_off(WORKFLOW, "2026-03-01T21:10:00Z")
                ] }
            },
            {
                "name": MORE_MOTION,
                "rule": "light_on_motion",
                "given": { "streams": [watching()] },
                "when": {
                    "event": "MotionDetected",
                    "data": motion_data(),
                    "occurred_utc": "2026-03-01T21:05:00Z"
                },
                "then": { "effects": [
                    cancel_switch_off(WORKFLOW),
                    schedule_switch_off(WORKFLOW, "2026-03-01T21:15:00Z")
                ] }
            },
            {
                "name": NO_LAMP,
                "rule": "no_lamp_no_light",
                "given": { "lookups": { "room_to_lamp": { "porch": PORCH_LAMP_ID } } },
                "when": motion(),
                "then": { "effects": [{ "save": [failed("No lamp lights room hall.")] }] }
            },
            {
                "name": FAILED,
                "rule": "no_lamp_no_light",
                "given": { "streams": [gave_up()] },
                "when": motion(),
                "then": { "effects": [] }
            },
            {
                "name": REFUSED,
                "rule": "refused_switch_fails",
                "given": { "streams": [lamp_installed(LAMP)], "lookups": hall_lit() },
                "when": motion(),
                "outcomes": [{ "key": format!("{WORKFLOW}:switch-on"), "rejected": "The lamp is broken." }],
                "then": { "effects": [
                    { "save": [started()] },
                    switch_on(WORKFLOW),
                    { "save": [failed("The lamp is broken.")] }
                ] }
            },
            {
                "name": CONFLICT,
                "rule": "light_on_motion",
                "given": { "streams": [lamp_installed(LAMP)], "lookups": hall_lit() },
                "when": motion(),
                "outcomes": [{
                    "key": format!("{WORKFLOW}:switch-on"),
                    "conflict": { "stream": LAMP, "expected_version": 1 }
                }],
                "then": {
                    "effects": [{ "save": [started()] }, switch_on(WORKFLOW)],
                    "error": { "message": format!("Concurrency conflict on stream {LAMP} at expected version 1.") }
                }
            },
            {
                "name": UNANSWERED,
                "rule": "light_on_motion",
                "given": { "streams": [lamp_installed(LAMP)], "lookups": hall_lit() },
                "when": motion(),
                "outcomes": [{
                    "key": format!("{WORKFLOW}:switch-on"),
                    "failed": "The lamp controller did not answer."
                }],
                "then": {
                    "effects": [{ "save": [started()] }, switch_on(WORKFLOW)],
                    "error": { "message": "The lamp controller did not answer." }
                }
            },
            {
                "name": NOT_INSTALLED,
                "rule": "light_on_motion",
                "given": { "lookups": hall_lit() },
                "when": motion(),
                "then": {
                    "effects": [{ "save": [started()] }],
                    "error": { "message": format!("Lamp {LAMP_ID} is not installed.") }
                }
            },
            {
                "name": OTHER_TENANT,
                "rule": "light_on_motion",
                "given": { "streams": [lamp_installed(TENANT_LAMP)], "lookups": hall_lit() },
                "when": { "event": "MotionDetected", "data": motion_data(), "tenant": TENANT },
                "then": { "effects": [
                    { "save": [started()] },
                    switch_on(TENANT_WORKFLOW),
                    cancel_switch_off(TENANT_WORKFLOW),
                    schedule_switch_off(TENANT_WORKFLOW, "2026-03-01T21:10:00Z")
                ] }
            },
            {
                "name": QUIET,
                "rule": "off_after_quiet",
                "given": { "streams": [watching()] },
                "when": quiet(),
                "minted": [REQUEST_ID],
                "then": { "effects": [{ "save": [switch_off_requested()] }, switch_off()] }
            },
            {
                "name": QUIET_REFUSED,
                "rule": "off_after_quiet",
                "given": { "streams": [watching()] },
                "when": quiet(),
                "minted": [REQUEST_ID],
                "outcomes": [{ "key": switch_off_key(), "rejected": "The lamp is stuck." }],
                "then": {
                    "effects": [{ "save": [switch_off_requested()] }, switch_off()],
                    "error": { "message": "The lamp is stuck." }
                }
            },
            {
                "name": QUIET_UNKNOWN,
                "rule": "off_after_quiet",
                "when": quiet(),
                "then": {
                    "effects": [],
                    "error": { "message": format!("No night light watches sensor {SENSOR_ID}.") }
                }
            },
            {
                "name": QUIET_FAILED,
                "rule": "off_after_quiet",
                "given": { "streams": [gave_up()] },
                "when": quiet(),
                "then": { "effects": [] }
            }
        ]
    })
}

fn lamp_installed(stream: &str) -> Value {
    json!({
        "stream": stream,
        "events": [{ "type": "LampInstalled", "data": { "lamp_id": LAMP_ID, "room": "hall" } }]
    })
}

fn watching() -> Value {
    json!({ "stream": WORKFLOW, "events": [started()] })
}

fn gave_up() -> Value {
    json!({ "stream": WORKFLOW, "events": [failed("No lamp lights room hall.")] })
}

fn started() -> Value {
    json!({ "type": "NightLightStarted", "data": { "sensor_id": SENSOR_ID, "lamp_id": LAMP_ID } })
}

fn failed(reason: &str) -> Value {
    json!({ "type": "NightLightFailed", "data": { "reason": reason } })
}

fn switch_off_requested() -> Value {
    json!({ "type": "SwitchOffRequested", "data": { "request_id": REQUEST_ID } })
}

fn hall_lit() -> Value {
    json!({ "room_to_lamp": { "hall": LAMP_ID } })
}

fn motion_data() -> Value {
    json!({ "sensor_id": SENSOR_ID, "room": "hall" })
}

fn motion() -> Value {
    json!({ "event": "MotionDetected", "data": motion_data() })
}

fn quiet() -> Value {
    json!({ "timeout": "TurnOffNightLight", "data": { "sensor_id": SENSOR_ID } })
}

fn switch_on(workflow: &str) -> Value {
    json!({ "send": {
        "command": "SwitchOn",
        "key": format!("{workflow}:switch-on"),
        "data": { "lamp_id": LAMP_ID }
    } })
}

fn switch_off_key() -> String {
    format!("{WORKFLOW}:switch-off:9a4e2c713b5d4f088c16e2d7a0b95f34")
}

fn switch_off() -> Value {
    json!({ "send": { "command": "SwitchOff", "key": switch_off_key(), "data": { "lamp_id": LAMP_ID } } })
}

fn cancel_switch_off(workflow: &str) -> Value {
    json!({ "cancel": { "stream": workflow, "step": "switch-off", "reason": "Motion detected again." } })
}

fn schedule_switch_off(workflow: &str, fire_at: &str) -> Value {
    json!({ "schedule": {
        "command": "TurnOffNightLight",
        "stream": workflow,
        "step": "switch-off",
        "fire_at": fire_at,
        "data": { "sensor_id": SENSOR_ID }
    } })
}

fn scenario<'a>(specification: &'a mut Value, name: &str) -> &'a mut Value {
    specification["scenarios"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|scenario| scenario["name"] == name)
        .unwrap_or_else(|| panic!("the specification has no scenario named '{name}'"))
}

fn without_scenarios(specification: &mut Value, names: &[&str]) {
    specification["scenarios"]
        .as_array_mut()
        .unwrap()
        .retain(|scenario| !names.iter().any(|name| scenario["name"] == *name));
}

// The runner reads files, the way a workflow crate's test calls it. Each test writes its own file
// under Cargo's scratch directory for integration tests and removes it before asserting.
fn run_text<P: ProcessManager>(file: &str, text: &str) -> Result<WorkflowSummary, Report> {
    let path = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("{file}-{}.scenarios.json", std::process::id()));
    std::fs::write(&path, text).unwrap();
    let result = scenarios::verify_process_manager::<P>(&path);
    std::fs::remove_file(&path).unwrap();
    result
}

fn run<P: ProcessManager>(file: &str, specification: &Value) -> Result<WorkflowSummary, Report> {
    run_text::<P>(file, &serde_json::to_string_pretty(specification).unwrap())
}

fn problems<P: ProcessManager>(file: &str, specification: &Value) -> Vec<String> {
    match run::<P>(file, specification) {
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
    let summary = run::<NightLight<SOUND>>("complete", &specification())
        .unwrap_or_else(|report| panic!("{report}"));

    assert_eq!(
        summary,
        WorkflowSummary {
            scenarios: 13,
            rules: 4
        }
    );
}

// The specification itself

#[test]
fn a_file_written_for_another_process_manager_is_refused() {
    let mut specification = specification();
    specification["process_manager"] = json!("Thermostat");

    assert_reported(
        &problems::<NightLight<SOUND>>("other-pm", &specification),
        "the file specifies 'Thermostat' but is being run against 'NightLight'",
    );
}

#[test]
fn a_scenario_name_used_twice_is_reported() {
    let mut specification = specification();
    scenario(&mut specification, MORE_MOTION)["name"] = json!(FIRST_MOTION);

    assert_reported(
        &problems::<NightLight<SOUND>>("twice", &specification),
        &format!("scenario name '{FIRST_MOTION}' is used twice"),
    );
}

#[test]
fn a_rule_declared_twice_is_reported() {
    let mut specification = specification();
    specification["rules"]
        .as_array_mut()
        .unwrap()
        .push(json!({ "id": "off_after_quiet", "rule": "Said twice." }));

    assert_reported(
        &problems::<NightLight<SOUND>>("rule-twice", &specification),
        "rule 'off_after_quiet' is declared twice",
    );
}

#[test]
fn a_scenario_naming_an_undeclared_rule_is_reported() {
    let mut specification = specification();
    scenario(&mut specification, QUIET)["rule"] = json!("off_at_dawn");

    assert_reported(
        &problems::<NightLight<SOUND>>("undeclared-rule", &specification),
        &format!("scenario '{QUIET}': names rule 'off_at_dawn', which the file does not declare"),
    );
}

#[test]
fn a_rule_no_scenario_demonstrates_is_reported() {
    let mut specification = specification();
    without_scenarios(&mut specification, &[REFUSED]);

    assert_reported(
        &problems::<NightLight<SOUND>>("undemonstrated", &specification),
        "rule 'refused_switch_fails' has no scenario demonstrating it",
    );
}

#[test]
fn a_misspelled_key_makes_the_file_unreadable() {
    let mut specification = specification();
    let then = &mut scenario(&mut specification, QUIET)["then"];
    then["efects"] = then["effects"].take();
    then.as_object_mut().unwrap().remove("effects");

    let problems = problems::<NightLight<SOUND>>("misspelled", &specification);
    assert_eq!(problems.len(), 1);
    assert_reported(
        &problems,
        "not a valid specification: unknown field `efects`",
    );
}

#[test]
fn a_lookup_key_written_twice_makes_the_file_unreadable() {
    // serde_json keeps the last of two equal keys without a word, so the file is written as text.
    let text = serde_json::to_string(&specification()).unwrap();
    let once = format!("\"room_to_lamp\":{{\"hall\":\"{LAMP_ID}\"}}");
    assert!(text.contains(&once));
    let twice = text.replacen(
        &once,
        &format!("\"room_to_lamp\":{{\"hall\":\"{LAMP_ID}\",\"hall\":\"{SENSOR_ID}\"}}"),
        1,
    );

    let problems = match run_text::<NightLight<SOUND>>("lookup-twice", &twice) {
        Ok(summary) => panic!("the runner passed a specification it should refuse: {summary:?}"),
        Err(report) => report.problems().to_vec(),
    };
    assert_reported(&problems, "key 'hall' appears twice");
}

#[test]
fn a_missing_file_is_reported() {
    let path = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join("no-such-workflow.scenarios.json");
    let report = scenarios::verify_process_manager::<NightLight<SOUND>>(&path).unwrap_err();
    assert_reported(report.problems(), "cannot read the file");
}

// The delivery

#[test]
fn a_delivery_naming_both_an_event_and_a_timeout_is_reported() {
    let mut specification = specification();
    scenario(&mut specification, QUIET)["when"]["event"] = json!("MotionDetected");

    assert_reported(
        &problems::<NightLight<SOUND>>("both", &specification),
        &format!(
            "scenario '{QUIET}': when: names an event and a timeout; a delivery is one of them"
        ),
    );
}

#[test]
fn an_event_the_process_manager_does_not_react_to_is_reported() {
    let mut specification = specification();
    scenario(&mut specification, FIRST_MOTION)["when"]["event"] = json!("DoorOpened");

    assert_reported(
        &problems::<NightLight<SOUND>>("unreacted", &specification),
        &format!("scenario '{FIRST_MOTION}': when: NightLight does not react to 'DoorOpened'"),
    );
}

#[test]
fn a_malformed_event_is_reported() {
    let mut specification = specification();
    scenario(&mut specification, FIRST_MOTION)["when"]["data"]
        .as_object_mut()
        .unwrap()
        .remove("room");

    assert_reported(
        &problems::<NightLight<SOUND>>("malformed-event", &specification),
        &format!(
            "scenario '{FIRST_MOTION}': when: stored 'MotionDetected' at version 1 does not match its shape: missing field `room`"
        ),
    );
}

#[test]
fn a_timeout_given_a_schema_version_is_reported() {
    let mut specification = specification();
    scenario(&mut specification, QUIET)["when"]["version"] = json!(1);

    assert_reported(
        &problems::<NightLight<SOUND>>("timeout-version", &specification),
        &format!("scenario '{QUIET}': when: a timeout has no schema version"),
    );
}

// The world

#[test]
fn a_given_stream_with_a_malformed_id_is_reported() {
    let mut specification = specification();
    scenario(&mut specification, QUIET)["given"]["streams"][0]["stream"] = json!("pm-night-light");

    assert_reported(
        &problems::<NightLight<SOUND>>("malformed-stream", &specification),
        &format!("scenario '{QUIET}': given: 'pm-night-light' is not a valid stream id"),
    );
}

#[test]
fn a_given_stream_of_another_tenant_is_reported() {
    let mut specification = specification();
    scenario(&mut specification, FIRST_MOTION)["given"]["streams"][0]["stream"] =
        json!(TENANT_LAMP);

    assert_reported(
        &problems::<NightLight<SOUND>>("other-tenant", &specification),
        &format!(
            "scenario '{FIRST_MOTION}': given: stream '{TENANT_LAMP}' belongs to tenant {TENANT}, \
             but the delivery is for tenant 00000000-0000-0000-0000-000000000001"
        ),
    );
}

#[test]
fn a_given_stream_listed_twice_is_reported() {
    let mut specification = specification();
    scenario(&mut specification, QUIET)["given"]["streams"]
        .as_array_mut()
        .unwrap()
        .push(watching());

    assert_reported(
        &problems::<NightLight<SOUND>>("stream-twice", &specification),
        &format!("scenario '{QUIET}': given: stream '{WORKFLOW}' is listed twice"),
    );
}

#[test]
fn a_given_history_the_process_manager_cannot_replay_is_reported_with_its_version() {
    let mut specification = specification();
    scenario(&mut specification, QUIET)["given"]["streams"][0]["events"]
        .as_array_mut()
        .unwrap()
        .push(started());

    assert_reported(
        &problems::<NightLight<SOUND>>("unreplayable", &specification),
        &format!(
            "scenario '{QUIET}': the reaction failed: stream {WORKFLOW} cannot be read at version 2"
        ),
    );
}

#[test]
fn a_given_event_the_aggregate_does_not_know_is_reported_with_its_version() {
    let mut specification = specification();
    scenario(&mut specification, FIRST_MOTION)["given"]["streams"][0]["events"][0]["type"] =
        json!("LampMoved");

    assert_reported(
        &problems::<NightLight<SOUND>>("unknown-given", &specification),
        &format!(
            "scenario '{FIRST_MOTION}': the reaction failed: stream {LAMP} cannot be read at \
             version 1: unknown event type 'LampMoved'"
        ),
    );
}

#[test]
fn a_given_event_at_a_version_the_codec_cannot_read_is_reported() {
    let mut specification = specification();
    scenario(&mut specification, FIRST_MOTION)["given"]["streams"][0]["events"][0]["version"] =
        json!(2);

    assert_reported(
        &problems::<NightLight<SOUND>>("given-version", &specification),
        &format!(
            "scenario '{FIRST_MOTION}': the reaction failed: stream {LAMP} cannot be read at \
             version 1: event type 'LampInstalled' has no schema version 2"
        ),
    );
}

#[test]
fn an_aggregate_history_the_aggregate_refuses_to_replay_fails_the_reaction() {
    let mut specification = specification();
    scenario(&mut specification, FIRST_MOTION)["given"]["streams"] = json!([{
        "stream": LAMP,
        "events": [{ "type": "SwitchedOn", "data": { "lamp_id": LAMP_ID } }]
    }]);

    assert_reported(
        &problems::<NightLight<SOUND>>("refused-history", &specification),
        &format!(
            "scenario '{FIRST_MOTION}': the reaction failed: stream {LAMP} cannot be read at \
             version 1: Lamp cannot apply SwitchedOn: the lamp has not been installed"
        ),
    );
}

#[test]
fn a_second_creation_in_an_aggregate_history_names_its_version() {
    let mut specification = specification();
    scenario(&mut specification, FIRST_MOTION)["given"]["streams"] = json!([{
        "stream": LAMP,
        "events": [
            { "type": "LampInstalled", "data": { "lamp_id": LAMP_ID, "room": "hall" } },
            { "type": "LampInstalled", "data": { "lamp_id": LAMP_ID, "room": "hall" } }
        ]
    }]);

    assert_reported(
        &problems::<NightLight<SOUND>>("second-creation", &specification),
        &format!(
            "scenario '{FIRST_MOTION}': the reaction failed: stream {LAMP} cannot be read at \
             version 2: Lamp cannot apply LampInstalled: the lamp is already installed"
        ),
    );
}

#[test]
fn an_outcome_for_a_key_the_reaction_never_sends_is_reported() {
    let mut specification = specification();
    scenario(&mut specification, FIRST_MOTION)["outcomes"] =
        json!([{ "key": format!("{WORKFLOW}:switch-of"), "rejected": "Misspelled." }]);

    assert_reported(
        &problems::<NightLight<SOUND>>("unused-outcome", &specification),
        &format!(
            "scenario '{FIRST_MOTION}': outcome for key '{WORKFLOW}:switch-of' was never used: \
             the reaction sent nothing under it"
        ),
    );
}

#[test]
fn an_outcome_written_twice_for_one_key_is_reported() {
    let mut specification = specification();
    let outcomes = scenario(&mut specification, REFUSED)["outcomes"]
        .as_array_mut()
        .unwrap();
    outcomes.push(outcomes[0].clone());

    assert_reported(
        &problems::<NightLight<SOUND>>("outcome-twice", &specification),
        &format!("scenario '{REFUSED}': outcomes: key '{WORKFLOW}:switch-on' is answered twice"),
    );
}

#[test]
fn an_outcome_that_both_rejects_and_conflicts_is_reported() {
    let mut specification = specification();
    scenario(&mut specification, REFUSED)["outcomes"][0]["conflict"] =
        json!({ "stream": LAMP, "expected_version": 1 });

    assert_reported(
        &problems::<NightLight<SOUND>>("outcome-both", &specification),
        &format!(
            "scenario '{REFUSED}': outcomes: key '{WORKFLOW}:switch-on' needs exactly one of \
             rejected, conflict and failed"
        ),
    );
}

#[test]
fn an_outcome_that_both_rejects_and_fails_is_reported() {
    let mut specification = specification();
    scenario(&mut specification, REFUSED)["outcomes"][0]["failed"] =
        json!("The lamp controller did not answer.");

    assert_reported(
        &problems::<NightLight<SOUND>>("outcome-rejects-and-fails", &specification),
        &format!(
            "scenario '{REFUSED}': outcomes: key '{WORKFLOW}:switch-on' needs exactly one of \
             rejected, conflict and failed"
        ),
    );
}

#[test]
fn a_pipeline_failure_escapes_with_its_own_text() {
    let mut specification = specification();
    scenario(&mut specification, UNANSWERED)["then"] = json!({
        "effects": [
            { "save": [started()] },
            switch_on(WORKFLOW),
            { "save": [failed("The lamp controller did not answer.")] }
        ]
    });

    assert_reported(
        &problems::<NightLight<SOUND>>("failure-recorded", &specification),
        &format!(
            "scenario '{UNANSWERED}': the reaction failed: The lamp controller did not answer."
        ),
    );
}

#[test]
fn a_minted_id_the_reaction_never_asks_for_is_reported() {
    let mut specification = specification();
    scenario(&mut specification, FIRST_MOTION)["minted"] = json!([REQUEST_ID]);

    assert_reported(
        &problems::<NightLight<SOUND>>("unused-mint", &specification),
        &format!(
            "scenario '{FIRST_MOTION}': the scenario mints 1 id(s) the reaction never asked for: \
             {REQUEST_ID}"
        ),
    );
}

#[test]
fn a_reaction_that_asks_for_more_ids_than_the_scenario_mints_is_reported() {
    let mut specification = specification();
    scenario(&mut specification, QUIET)
        .as_object_mut()
        .unwrap()
        .remove("minted");

    assert_reported(
        &problems::<NightLight<SOUND>>("overdrawn", &specification),
        &format!("scenario '{QUIET}': the reaction asked for 1 more id(s) than the scenario mints"),
    );
}

// Effects and errors

#[test]
fn a_scenario_whose_effects_differ_is_reported_with_both_lists() {
    let mut specification = specification();
    scenario(&mut specification, FIRST_MOTION)["then"]["effects"][1]["send"]["data"]["lamp_id"] =
        json!(SENSOR_ID);

    let problems = problems::<NightLight<SOUND>>("differ", &specification);
    assert_reported(
        &problems,
        &format!("scenario '{FIRST_MOTION}': effects differ from [1]"),
    );
    assert_reported(
        &problems,
        &format!("send SwitchOn under {WORKFLOW}:switch-on: {{\"lamp_id\":\"{SENSOR_ID}\"}}"),
    );
    assert_reported(
        &problems,
        &format!("send SwitchOn under {WORKFLOW}:switch-on: {{\"lamp_id\":\"{LAMP_ID}\"}}"),
    );
}

#[test]
fn effects_in_another_order_are_reported() {
    let mut specification = specification();
    scenario(&mut specification, FIRST_MOTION)["then"]["effects"]
        .as_array_mut()
        .unwrap()
        .swap(2, 3);

    assert_reported(
        &problems::<NightLight<SOUND>>("order", &specification),
        &format!("scenario '{FIRST_MOTION}': effects differ from [2]"),
    );
}

#[test]
fn a_missing_effect_and_an_extra_effect_are_each_reported() {
    let mut fewer = specification();
    scenario(&mut fewer, FIRST_MOTION)["then"]["effects"]
        .as_array_mut()
        .unwrap()
        .pop();
    assert_reported(
        &problems::<NightLight<SOUND>>("fewer", &fewer),
        &format!("scenario '{FIRST_MOTION}': effects differ from [3]"),
    );

    let mut more = specification();
    scenario(&mut more, QUIET_FAILED)["then"]["effects"] = json!([cancel_switch_off(WORKFLOW)]);
    assert_reported(
        &problems::<NightLight<SOUND>>("more", &more),
        &format!("scenario '{QUIET_FAILED}': effects differ from [0]"),
    );
}

#[test]
fn every_field_of_every_effect_is_compared() {
    let changes: [(&str, usize, &str, &str, Value); 11] = [
        (
            "send-key",
            1,
            "send",
            "key",
            json!(format!("{WORKFLOW}:switch-up")),
        ),
        ("send-command", 1, "send", "command", json!("SwitchOff")),
        (
            "cancel-stream",
            2,
            "cancel",
            "stream",
            json!(TENANT_WORKFLOW),
        ),
        ("cancel-step", 2, "cancel", "step", json!("switch-on")),
        (
            "cancel-reason",
            2,
            "cancel",
            "reason",
            json!("Motion detected."),
        ),
        (
            "schedule-stream",
            3,
            "schedule",
            "stream",
            json!(TENANT_WORKFLOW),
        ),
        ("schedule-step", 3, "schedule", "step", json!("switch-on")),
        (
            "schedule-fire",
            3,
            "schedule",
            "fire_at",
            json!("2026-03-01T21:10:01Z"),
        ),
        (
            "schedule-data",
            3,
            "schedule",
            "data",
            json!({ "sensor_id": LAMP_ID }),
        ),
        (
            "schedule-command",
            3,
            "schedule",
            "command",
            json!("TurnOnNightLight"),
        ),
        ("save-data", 0, "save", "", json!([failed("Started.")])),
    ];
    for (file, index, kind, field, value) in changes {
        let mut specification = specification();
        let effect = &mut scenario(&mut specification, FIRST_MOTION)["then"]["effects"][index];
        if field.is_empty() {
            effect[kind] = value;
        } else {
            effect[kind][field] = value;
        }
        assert_reported(
            &problems::<NightLight<SOUND>>(file, &specification),
            &format!("scenario '{FIRST_MOTION}': effects differ from [{index}]"),
        );
    }
}

#[test]
fn an_expected_command_that_does_not_read_is_reported() {
    let mut specification = specification();
    scenario(&mut specification, FIRST_MOTION)["then"]["effects"][1]["send"]["data"]["watts"] =
        json!(60);

    assert_reported(
        &problems::<NightLight<SOUND>>("unreadable-send", &specification),
        &format!(
            "scenario '{FIRST_MOTION}': then.effects[1]: command 'SwitchOn' does not match its \
             shape: unknown field `watts`"
        ),
    );
}

#[test]
fn an_expected_failure_that_does_not_happen_is_reported() {
    let mut specification = specification();
    scenario(&mut specification, QUIET)["then"]["error"] =
        json!({ "message": "The lamp is stuck." });

    assert_reported(
        &problems::<NightLight<SOUND>>("no-failure", &specification),
        &format!(
            "scenario '{QUIET}': expected the reaction to fail with\n      The lamp is stuck.\n    \
             but it succeeded"
        ),
    );
}

#[test]
fn an_unexpected_failure_is_reported_with_its_message() {
    let mut specification = specification();
    scenario(&mut specification, QUIET_REFUSED)["then"]
        .as_object_mut()
        .unwrap()
        .remove("error");

    assert_reported(
        &problems::<NightLight<SOUND>>("unexpected-failure", &specification),
        &format!("scenario '{QUIET_REFUSED}': the reaction failed: The lamp is stuck."),
    );
}

#[test]
fn a_failure_with_another_message_is_reported() {
    let mut specification = specification();
    scenario(&mut specification, QUIET_REFUSED)["then"]["error"]["message"] =
        json!("The lamp is jammed.");

    assert_reported(
        &problems::<NightLight<SOUND>>("other-failure", &specification),
        &format!(
            "scenario '{QUIET_REFUSED}': the reaction failed with\n      The lamp is stuck.\n    \
             but the specification says\n      The lamp is jammed."
        ),
    );
}

// Coverage

#[test]
fn a_message_never_delivered_and_a_command_never_sent_are_reported() {
    let mut specification = specification();
    without_scenarios(
        &mut specification,
        &[QUIET, QUIET_REFUSED, QUIET_UNKNOWN, QUIET_FAILED],
    );
    specification["rules"].as_array_mut().unwrap().pop();

    let problems = problems::<NightLight<SOUND>>("never-delivered", &specification);
    assert_reported(
        &problems,
        "no passing scenario delivers 'TurnOffNightLight'",
    );
    assert_reported(&problems, "no passing scenario sends 'SwitchOff'");
    assert_reported(&problems, "no passing scenario saves 'SwitchOffRequested'");
}

#[test]
fn a_timeout_never_scheduled_is_reported() {
    let mut specification = specification();
    without_scenarios(
        &mut specification,
        &[FIRST_MOTION, MORE_MOTION, OTHER_TENANT],
    );

    assert_reported(
        &problems::<NightLight<SOUND>>("never-scheduled", &specification),
        "no passing scenario schedules 'TurnOffNightLight'",
    );
}

#[test]
fn a_failing_scenario_covers_nothing() {
    let mut specification = specification();
    for name in [NO_LAMP, REFUSED] {
        scenario(&mut specification, name)["then"]["effects"] = json!([]);
    }

    assert_reported(
        &problems::<NightLight<SOUND>>("covers-nothing", &specification),
        "no passing scenario saves 'NightLightFailed'",
    );
}

// Defects in the process manager

#[test]
fn sending_before_saving_what_the_send_depends_on_is_reported() {
    assert_reported(
        &problems::<NightLight<SENDS_BEFORE_SAVING>>("send-first", &specification()),
        &format!("scenario '{QUIET}': effects differ from [0]"),
    );
}

#[test]
fn a_timeout_scheduled_for_the_wrong_time_is_reported() {
    assert_reported(
        &problems::<NightLight<SCHEDULES_LATE>>("late", &specification()),
        &format!("scenario '{FIRST_MOTION}': effects differ from [3]"),
    );
}

#[test]
fn a_command_sent_under_the_wrong_key_is_reported() {
    let problems = problems::<NightLight<SENDS_UNDER_THE_STEP_KEY>>("step-key", &specification());
    assert_reported(
        &problems,
        &format!("scenario '{QUIET}': effects differ from [1]"),
    );
    assert_reported(
        &problems,
        &format!(
            "scenario '{QUIET_REFUSED}': outcome for key '{}' was never used",
            switch_off_key()
        ),
    );
}

#[test]
fn a_refusal_the_process_manager_ignores_is_reported() {
    assert_reported(
        &problems::<NightLight<IGNORES_A_REFUSAL>>("ignores", &specification()),
        &format!("scenario '{REFUSED}': effects differ from [2]"),
    );
}

#[test]
fn cancelling_another_step_is_reported() {
    assert_reported(
        &problems::<NightLight<CANCELS_ANOTHER_STEP>>("other-step", &specification()),
        &format!("scenario '{MORE_MOTION}': effects differ from [0]"),
    );
}

#[test]
fn a_message_list_naming_an_event_it_cannot_read_is_reported() {
    assert_reported(
        &problems::<NightLight<LISTS_AN_EVENT_IT_CANNOT_READ>>("event-list", &specification()),
        "Message::EVENT_TYPES lists 'MotionStopped' but Message::current_version does not know it",
    );
}

#[test]
fn a_message_list_naming_a_timeout_it_cannot_read_is_reported() {
    assert_reported(
        &problems::<NightLight<LISTS_A_TIMEOUT_IT_CANNOT_READ>>("timeout-list", &specification()),
        "Message::TIMEOUT_TYPES lists 'TurnOnNightLight' but Message::from_timeout does not know it",
    );
}

#[test]
fn scheduling_a_timeout_the_message_list_leaves_out_is_reported() {
    let problems =
        problems::<NightLight<LEAVES_A_TIMEOUT_OFF_ITS_LIST>>("unlisted-timeout", &specification());
    assert_reported(
        &problems,
        &format!(
            "scenario '{FIRST_MOTION}': schedules 'TurnOffNightLight', which \
             Message::TIMEOUT_TYPES does not list"
        ),
    );
    assert_reported(
        &problems,
        &format!(
            "scenario '{QUIET}': when: NightLight does not react to timeout 'TurnOffNightLight'"
        ),
    );
}

#[test]
fn sending_a_command_the_send_list_leaves_out_is_reported() {
    assert_reported(
        &problems::<NightLight<LEAVES_A_COMMAND_OFF_ITS_LIST>>("unlisted-send", &specification()),
        &format!("scenario '{QUIET}': sends 'SwitchOff', which SENDS does not list"),
    );
}

#[test]
fn saving_an_event_that_does_not_decode_from_its_own_encoding_is_reported() {
    assert_reported(
        &problems::<NightLight<SAVES_AN_EVENT_IT_CANNOT_READ>>("unreadable-save", &specification()),
        &format!(
            "scenario '{NO_LAMP}': NightLightFailed does not decode from its own encoding: stored \
             'NightLightFailed' at version 1 does not match its shape: missing field `reason`"
        ),
    );
}

#[test]
fn saving_an_event_its_codec_list_leaves_out_is_reported() {
    assert_reported(
        &problems::<NightLight<SAVES_AN_UNLISTED_EVENT>>("unlisted-save", &specification()),
        &format!(
            "scenario '{QUIET}': saves 'SwitchOffRequested', which Event::EVENT_TYPES does not list"
        ),
    );
}

#[test]
fn a_message_read_as_another_is_reported() {
    assert_reported(
        &problems::<NightLight<READS_AN_EVENT_AS_ANOTHER>>("read-as-another", &specification()),
        &format!("scenario '{FIRST_MOTION}': when: 'MotionDetected' was read as 'MotionStopped'"),
    );
}

#[test]
fn a_reaction_that_waits_on_the_outside_world_is_reported() {
    assert_reported(
        &problems::<NightLight<WAITS_ON_THE_OUTSIDE_WORLD>>("waits", &specification()),
        &format!(
            "scenario '{FIRST_MOTION}': the reaction waited on something outside its port, which \
             a specification cannot answer"
        ),
    );
}

#[test]
fn a_reaction_that_mints_an_id_it_was_not_given_is_reported() {
    assert_reported(
        &problems::<NightLight<MINTS_AN_EXTRA_ID>>("extra-mint", &specification()),
        &format!("scenario '{QUIET}': the reaction asked for 1 more id(s) than the scenario mints"),
    );
}

#[test]
fn a_stream_prefix_outside_the_process_manager_family_is_reported_and_refused_on_save() {
    let problems =
        problems::<NightLight<OUTSIDE_THE_PM_FAMILY>>("aggregate-prefix", &specification());
    assert_reported(
        &problems,
        "STREAM_PREFIX 'night-light' is outside the pm- family process-manager streams use",
    );
    assert_reported(
        &problems,
        &format!(
            "scenario '{FIRST_MOTION}': the reaction failed: stream \
             night-light:5c0f3b2e8d144a7c9e261b7d4f0a3c58 is not a process-manager stream"
        ),
    );
}

#[test]
fn a_timeout_scheduled_under_a_blank_step_is_refused_as_the_delay_queue_would_refuse_it() {
    assert_reported(
        &problems::<NightLight<SCHEDULES_UNDER_A_BLANK_STEP>>("blank-step", &specification()),
        &format!(
            "scenario '{MORE_MOTION}': the reaction failed: a workflow step must not be blank"
        ),
    );
}

#[test]
fn an_event_list_naming_an_event_the_codec_cannot_read_is_reported() {
    assert_reported(
        &problems::<NightLight<LISTS_A_SAVE_IT_CANNOT_READ>>("save-list", &specification()),
        "Event::EVENT_TYPES lists 'NightLightPaused' but Event::current_version does not know it",
    );
}

#[test]
fn saving_a_stale_copy_of_the_process_is_a_conflict_as_the_store_would_make_it() {
    assert_reported(
        &problems::<NightLight<SAVES_A_STALE_COPY>>("stale", &specification()),
        &format!(
            "scenario '{QUIET}': the reaction failed: Concurrency conflict on stream {WORKFLOW} at \
             expected version 1."
        ),
    );
}

/// The toy process manager these tests run, and the lamp aggregate it commands. Each defect
/// constant wires one mistake into it.
mod night_light {
    use std::future::Future;
    use std::pin::Pin;
    use std::task::{Context, Poll};
    use std::time::Duration;

    use kernel::codec::{decode_command, decode_payload, encode_command, encode_payload};
    use kernel::{
        Aggregate, CodecError, Command, CommandBody, DecisionContext, DomainError, EventCodec,
        EventPayload, StreamPrefix, TimestampError, UnexpectedEvent,
    };
    use process_manager::{
        Cause, IdempotencyKey, InvalidKey, Message, PortError, ProcessManager, Sent, SystemActor,
        Timeout, WorkflowPort,
    };
    use serde::{Deserialize, Serialize};
    use uuid::Uuid;

    pub(super) const SOUND: u8 = 0;
    pub(super) const SENDS_BEFORE_SAVING: u8 = 1;
    pub(super) const SCHEDULES_LATE: u8 = 2;
    pub(super) const SENDS_UNDER_THE_STEP_KEY: u8 = 3;
    pub(super) const IGNORES_A_REFUSAL: u8 = 4;
    pub(super) const CANCELS_ANOTHER_STEP: u8 = 5;
    pub(super) const LISTS_AN_EVENT_IT_CANNOT_READ: u8 = 6;
    pub(super) const LISTS_A_TIMEOUT_IT_CANNOT_READ: u8 = 7;
    pub(super) const LEAVES_A_TIMEOUT_OFF_ITS_LIST: u8 = 8;
    pub(super) const LEAVES_A_COMMAND_OFF_ITS_LIST: u8 = 9;
    pub(super) const SAVES_AN_EVENT_IT_CANNOT_READ: u8 = 10;
    pub(super) const SAVES_AN_UNLISTED_EVENT: u8 = 11;
    pub(super) const READS_AN_EVENT_AS_ANOTHER: u8 = 12;
    pub(super) const WAITS_ON_THE_OUTSIDE_WORLD: u8 = 13;
    pub(super) const MINTS_AN_EXTRA_ID: u8 = 14;
    pub(super) const OUTSIDE_THE_PM_FAMILY: u8 = 15;
    pub(super) const SAVES_A_STALE_COPY: u8 = 16;
    pub(super) const LISTS_A_SAVE_IT_CANNOT_READ: u8 = 17;
    pub(super) const SCHEDULES_UNDER_A_BLANK_STEP: u8 = 18;

    // --- The lamp, the aggregate the night light commands --------------------------------------

    #[derive(Debug, Default)]
    pub(super) struct Lamp {
        installed: bool,
        lit: bool,
    }

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub(super) struct SwitchOn {
        pub(super) lamp_id: Uuid,
    }

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub(super) struct SwitchOff {
        pub(super) lamp_id: Uuid,
    }

    #[derive(Debug, PartialEq)]
    pub(super) enum LampCommand {
        SwitchOn(SwitchOn),
        SwitchOff(SwitchOff),
    }

    impl Command for LampCommand {
        const COMMAND_TYPES: &'static [&'static str] = &["SwitchOn", "SwitchOff"];
        const TYPE_NAMESPACE: &'static str = "Lighting.Commands";

        fn command_type(&self) -> &'static str {
            match self {
                Self::SwitchOn(_) => "SwitchOn",
                Self::SwitchOff(_) => "SwitchOff",
            }
        }

        fn aggregate_id(&self) -> Uuid {
            match self {
                Self::SwitchOn(command) => command.lamp_id,
                Self::SwitchOff(command) => command.lamp_id,
            }
        }

        fn decode(command_type: &str, payload: impl CommandBody) -> Result<Self, CodecError> {
            match command_type {
                "SwitchOn" => decode_command(command_type, payload).map(Self::SwitchOn),
                "SwitchOff" => decode_command(command_type, payload).map(Self::SwitchOff),
                _ => Err(CodecError::UnknownCommandType {
                    command_type: command_type.to_owned(),
                }),
            }
        }

        fn encode(&self) -> Result<String, CodecError> {
            match self {
                Self::SwitchOn(command) => encode_command("SwitchOn", command),
                Self::SwitchOff(command) => encode_command("SwitchOff", command),
            }
        }
    }

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    pub(super) struct LampInstalled {
        lamp_id: Uuid,
        room: String,
    }

    impl EventPayload for LampInstalled {
        const EVENT_TYPE: &'static str = "LampInstalled";
        const VERSION: u16 = 1;
    }

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    pub(super) struct SwitchedOn {
        lamp_id: Uuid,
    }

    impl EventPayload for SwitchedOn {
        const EVENT_TYPE: &'static str = "SwitchedOn";
        const VERSION: u16 = 1;
    }

    #[derive(Clone, Debug, PartialEq)]
    pub(super) enum LampEvent {
        Installed(LampInstalled),
        SwitchedOn(SwitchedOn),
    }

    impl EventCodec for LampEvent {
        const EVENT_TYPES: &'static [&'static str] = &["LampInstalled", "SwitchedOn"];

        fn event_type(&self) -> &'static str {
            match self {
                Self::Installed(_) => "LampInstalled",
                Self::SwitchedOn(_) => "SwitchedOn",
            }
        }

        fn event_version(&self) -> u16 {
            1
        }

        fn encode(&self) -> Result<String, CodecError> {
            match self {
                Self::Installed(event) => encode_payload(event),
                Self::SwitchedOn(event) => encode_payload(event),
            }
        }

        fn decode(event_type: &str, version: u16, payload: &str) -> Result<Self, CodecError> {
            match (event_type, version) {
                ("LampInstalled", 1) => {
                    decode_payload(event_type, version, payload).map(Self::Installed)
                }
                ("SwitchedOn", 1) => {
                    decode_payload(event_type, version, payload).map(Self::SwitchedOn)
                }
                ("LampInstalled" | "SwitchedOn", _) => Err(CodecError::UnknownSchemaVersion {
                    event_type: event_type.to_owned(),
                    version,
                }),
                _ => Err(CodecError::UnknownEventType {
                    event_type: event_type.to_owned(),
                }),
            }
        }

        fn current_version(event_type: &str) -> Option<u16> {
            Self::EVENT_TYPES.contains(&event_type).then_some(1)
        }
    }

    #[derive(Debug, thiserror::Error)]
    pub(super) enum LampError {
        #[error("The lamp is not installed.")]
        NotInstalled,
    }

    impl DomainError for LampError {
        fn code(&self) -> &'static str {
            "not_installed"
        }
    }

    impl Aggregate for Lamp {
        const NAME: &'static str = "Lamp";
        const STREAM_PREFIX: StreamPrefix = StreamPrefix::aggregate("lamp");

        type Command = LampCommand;
        type Event = LampEvent;
        type Error = LampError;

        fn decide(
            &self,
            command: &LampCommand,
            _context: &DecisionContext,
        ) -> Result<Vec<LampEvent>, LampError> {
            if !self.installed {
                return Err(LampError::NotInstalled);
            }
            match command {
                LampCommand::SwitchOn(command) if !self.lit => {
                    Ok(vec![LampEvent::SwitchedOn(SwitchedOn {
                        lamp_id: command.lamp_id,
                    })])
                }
                LampCommand::SwitchOn(_) | LampCommand::SwitchOff(_) => Ok(Vec::new()),
            }
        }

        // Like every aggregate, a lamp refuses a history that makes its state meaningless: an event
        // before it was installed, and a second installation.
        fn evolve(&mut self, event: &LampEvent) -> Result<(), UnexpectedEvent> {
            let refuse = |event_type, reason| UnexpectedEvent {
                aggregate: "Lamp",
                event_type,
                reason,
            };
            match event {
                LampEvent::Installed(_) if self.installed => {
                    return Err(refuse("LampInstalled", "the lamp is already installed"));
                }
                LampEvent::SwitchedOn(_) if !self.installed => {
                    return Err(refuse("SwitchedOn", "the lamp has not been installed"));
                }
                LampEvent::Installed(_) => self.installed = true,
                LampEvent::SwitchedOn(_) => self.lit = true,
            }
            Ok(())
        }
    }

    // --- The night light ----------------------------------------------------------------------

    const ROOM_TO_LAMP: &str = "room_to_lamp";
    const SWITCH_ON: &str = "switch-on";
    const SWITCH_OFF: &str = "switch-off";
    const QUIET_SPAN: Duration = Duration::from_secs(10 * 60);

    #[derive(Debug, Default)]
    pub(super) enum NightLight<const DEFECT: u8> {
        #[default]
        New,
        Watching {
            lamp_id: Uuid,
        },
        Failed,
    }

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    pub(super) struct NightLightStarted {
        sensor_id: Uuid,
        lamp_id: Uuid,
    }

    impl EventPayload for NightLightStarted {
        const EVENT_TYPE: &'static str = "NightLightStarted";
        const VERSION: u16 = 1;
    }

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    pub(super) struct NightLightFailed {
        reason: String,
    }

    impl EventPayload for NightLightFailed {
        const EVENT_TYPE: &'static str = "NightLightFailed";
        const VERSION: u16 = 1;
    }

    #[derive(Serialize)]
    struct FailedUnderAnotherName<'a> {
        cause: &'a str,
    }

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    pub(super) struct SwitchOffRequested {
        request_id: Uuid,
    }

    impl EventPayload for SwitchOffRequested {
        const EVENT_TYPE: &'static str = "SwitchOffRequested";
        const VERSION: u16 = 1;
    }

    #[derive(Clone, Debug, PartialEq)]
    pub(super) enum NightLightEvent<const DEFECT: u8> {
        Started(NightLightStarted),
        Failed(NightLightFailed),
        SwitchOffRequested(SwitchOffRequested),
    }

    impl<const DEFECT: u8> EventCodec for NightLightEvent<DEFECT> {
        const EVENT_TYPES: &'static [&'static str] = match DEFECT {
            SAVES_AN_UNLISTED_EVENT => &["NightLightStarted", "NightLightFailed"],
            LISTS_A_SAVE_IT_CANNOT_READ => &[
                "NightLightStarted",
                "NightLightFailed",
                "SwitchOffRequested",
                "NightLightPaused",
            ],
            _ => &[
                "NightLightStarted",
                "NightLightFailed",
                "SwitchOffRequested",
            ],
        };

        fn event_type(&self) -> &'static str {
            match self {
                Self::Started(_) => "NightLightStarted",
                Self::Failed(_) => "NightLightFailed",
                Self::SwitchOffRequested(_) => "SwitchOffRequested",
            }
        }

        fn event_version(&self) -> u16 {
            1
        }

        fn encode(&self) -> Result<String, CodecError> {
            match self {
                Self::Started(event) => encode_payload(event),
                Self::Failed(event) if DEFECT == SAVES_AN_EVENT_IT_CANNOT_READ => {
                    serde_json::to_string(&FailedUnderAnotherName {
                        cause: &event.reason,
                    })
                    .map_err(|source| CodecError::Encode {
                        event_type: "NightLightFailed",
                        source,
                    })
                }
                Self::Failed(event) => encode_payload(event),
                Self::SwitchOffRequested(event) => encode_payload(event),
            }
        }

        fn decode(event_type: &str, version: u16, payload: &str) -> Result<Self, CodecError> {
            match event_type {
                "NightLightStarted" => {
                    decode_payload(event_type, version, payload).map(Self::Started)
                }
                "NightLightFailed" => {
                    decode_payload(event_type, version, payload).map(Self::Failed)
                }
                "SwitchOffRequested" => {
                    decode_payload(event_type, version, payload).map(Self::SwitchOffRequested)
                }
                _ => Err(CodecError::UnknownEventType {
                    event_type: event_type.to_owned(),
                }),
            }
        }

        fn current_version(event_type: &str) -> Option<u16> {
            [
                "NightLightStarted",
                "NightLightFailed",
                "SwitchOffRequested",
            ]
            .contains(&event_type)
            .then_some(1)
        }
    }

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    pub(super) struct MotionDetected {
        sensor_id: Uuid,
        room: String,
    }

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub(super) struct TurnOffNightLight {
        sensor_id: Uuid,
    }

    impl Timeout for TurnOffNightLight {
        const COMMAND_TYPE: &'static str = "TurnOffNightLight";
        const TYPE_NAMESPACE: &'static str = "Lighting.Timeouts";
    }

    #[derive(Debug)]
    pub(super) enum NightLightMessage<const DEFECT: u8> {
        Motion(MotionDetected),
        Quiet(TurnOffNightLight),
    }

    impl<const DEFECT: u8> Message for NightLightMessage<DEFECT> {
        const EVENT_TYPES: &'static [&'static str] = match DEFECT {
            LISTS_AN_EVENT_IT_CANNOT_READ => &["MotionDetected", "MotionStopped"],
            _ => &["MotionDetected"],
        };
        const TIMEOUT_TYPES: &'static [&'static str] = match DEFECT {
            LISTS_A_TIMEOUT_IT_CANNOT_READ => &["TurnOffNightLight", "TurnOnNightLight"],
            LEAVES_A_TIMEOUT_OFF_ITS_LIST => &[],
            _ => &["TurnOffNightLight"],
        };

        fn current_version(event_type: &str) -> Option<u16> {
            (event_type == "MotionDetected").then_some(1)
        }

        fn from_event(event_type: &str, version: u16, payload: &str) -> Result<Self, CodecError> {
            match (event_type, version) {
                ("MotionDetected", 1) => {
                    decode_payload(event_type, version, payload).map(Self::Motion)
                }
                ("MotionDetected", _) => Err(CodecError::UnknownSchemaVersion {
                    event_type: event_type.to_owned(),
                    version,
                }),
                _ => Err(CodecError::UnknownEventType {
                    event_type: event_type.to_owned(),
                }),
            }
        }

        fn from_timeout(command_type: &str, payload: &str) -> Result<Self, CodecError> {
            match command_type {
                "TurnOffNightLight" => decode_command(command_type, payload).map(Self::Quiet),
                _ => Err(CodecError::UnknownCommandType {
                    command_type: command_type.to_owned(),
                }),
            }
        }

        fn message_type(&self) -> &'static str {
            match self {
                Self::Motion(_) if DEFECT == READS_AN_EVENT_AS_ANOTHER => "MotionStopped",
                Self::Motion(_) => "MotionDetected",
                Self::Quiet(_) => "TurnOffNightLight",
            }
        }
    }

    #[derive(Debug, thiserror::Error)]
    pub(super) enum NightLightError {
        #[error("Lamp {lamp_id} is not installed.")]
        NotInstalled { lamp_id: Uuid },
        #[error("No night light watches sensor {sensor_id}.")]
        Unknown { sensor_id: Uuid },
        #[error("{message}")]
        Refused { message: String },
        #[error(transparent)]
        Port(#[from] PortError),
        #[error(transparent)]
        Key(#[from] InvalidKey),
        #[error(transparent)]
        Unapplied(#[from] UnexpectedEvent),
        #[error(transparent)]
        Time(#[from] TimestampError),
    }

    impl<const DEFECT: u8> ProcessManager for NightLight<DEFECT> {
        const NAME: &'static str = "NightLight";
        const STREAM_PREFIX: StreamPrefix = if DEFECT == OUTSIDE_THE_PM_FAMILY {
            StreamPrefix::aggregate("night-light")
        } else {
            StreamPrefix::process_manager("pm-night-light")
        };
        const ACTOR: SystemActor = SystemActor {
            id: Uuid::from_u128(0x0a3f_0514_d51a_4699_9e3b_d311_e5c5_7036),
            service_name: "pm:night-light",
        };
        const SENDS: &'static [&'static str] = if DEFECT == LEAVES_A_COMMAND_OFF_ITS_LIST {
            &["SwitchOn"]
        } else {
            &["SwitchOn", "SwitchOff"]
        };

        type Event = NightLightEvent<DEFECT>;
        type Message = NightLightMessage<DEFECT>;
        type Error = NightLightError;

        fn evolve(&mut self, event: &NightLightEvent<DEFECT>) -> Result<(), UnexpectedEvent> {
            let refuse = |reason| UnexpectedEvent {
                aggregate: "NightLight",
                event_type: event.event_type(),
                reason,
            };
            match (&*self, event) {
                (Self::New, NightLightEvent::Started(started)) => {
                    *self = Self::Watching {
                        lamp_id: started.lamp_id,
                    };
                }
                (Self::New | Self::Watching { .. }, NightLightEvent::Failed(_)) => {
                    *self = Self::Failed;
                }
                (Self::Watching { .. }, NightLightEvent::SwitchOffRequested(_)) => {}
                (Self::Failed, _) => return Err(refuse("the night light already failed")),
                (Self::Watching { .. }, NightLightEvent::Started(_)) => {
                    return Err(refuse("the night light already started"));
                }
                (Self::New, NightLightEvent::SwitchOffRequested(_)) => {
                    return Err(refuse("the night light has not started"));
                }
            }
            Ok(())
        }

        async fn react<W: WorkflowPort>(
            message: &NightLightMessage<DEFECT>,
            cause: &Cause,
            port: &mut W,
        ) -> Result<(), NightLightError> {
            match message {
                NightLightMessage::Motion(motion) => Self::on_motion(motion, cause, port).await,
                NightLightMessage::Quiet(quiet) => Self::on_quiet(quiet, port).await,
            }
        }
    }

    impl<const DEFECT: u8> NightLight<DEFECT> {
        async fn on_motion<W: WorkflowPort>(
            motion: &MotionDetected,
            cause: &Cause,
            port: &mut W,
        ) -> Result<(), NightLightError> {
            let mut process = port.load::<Self>(motion.sensor_id).await?;
            if matches!(process.state(), Self::Failed) {
                return Ok(());
            }
            if matches!(process.state(), Self::New) {
                let Some(lamp_id) = port.look_up(ROOM_TO_LAMP, &motion.room).await? else {
                    process.record(NightLightEvent::Failed(NightLightFailed {
                        reason: format!("No lamp lights room {}.", motion.room),
                    }))?;
                    port.save(&mut process).await?;
                    return Ok(());
                };
                process.record(NightLightEvent::Started(NightLightStarted {
                    sensor_id: motion.sensor_id,
                    lamp_id,
                }))?;
                port.save(&mut process).await?;
                if port.history::<Lamp>(lamp_id).await?.is_empty() {
                    return Err(NightLightError::NotInstalled { lamp_id });
                }
                let key = IdempotencyKey::for_step(process.stream(), SWITCH_ON)?;
                let command = LampCommand::SwitchOn(SwitchOn { lamp_id });
                if let Sent::Rejected { message } = port.send::<Lamp>(command, &key).await?
                    && DEFECT != IGNORES_A_REFUSAL
                {
                    process.record(NightLightEvent::Failed(NightLightFailed {
                        reason: message,
                    }))?;
                    port.save(&mut process).await?;
                    return Ok(());
                }
            }
            let stream = process.stream().clone();
            let cancelled = if DEFECT == CANCELS_ANOTHER_STEP {
                SWITCH_ON
            } else {
                SWITCH_OFF
            };
            port.cancel(&stream, cancelled, "Motion detected again.")
                .await?;
            let quiet_span = if DEFECT == SCHEDULES_LATE {
                QUIET_SPAN + Duration::from_secs(60 * 60)
            } else {
                QUIET_SPAN
            };
            let timeout = TurnOffNightLight {
                sensor_id: motion.sensor_id,
            };
            let scheduled_at = if DEFECT == SCHEDULES_UNDER_A_BLANK_STEP {
                " "
            } else {
                SWITCH_OFF
            };
            port.schedule(
                &stream,
                scheduled_at,
                &timeout,
                cause.occurred_utc.plus(quiet_span)?,
            )
            .await?;
            if DEFECT == WAITS_ON_THE_OUTSIDE_WORLD {
                YieldOnce(false).await;
            }
            Ok(())
        }

        async fn on_quiet<W: WorkflowPort>(
            quiet: &TurnOffNightLight,
            port: &mut W,
        ) -> Result<(), NightLightError> {
            let mut process = port.load::<Self>(quiet.sensor_id).await?;
            let mut stale_copy = if DEFECT == SAVES_A_STALE_COPY {
                Some(port.load::<Self>(quiet.sensor_id).await?)
            } else {
                None
            };
            if !process.exists() {
                return Err(NightLightError::Unknown {
                    sensor_id: quiet.sensor_id,
                });
            }
            let &Self::Watching { lamp_id } = process.state() else {
                return Ok(());
            };
            let request_id = port.new_id();
            if DEFECT == MINTS_AN_EXTRA_ID {
                let _spare = port.new_id();
            }
            let key = if DEFECT == SENDS_UNDER_THE_STEP_KEY {
                IdempotencyKey::for_step(process.stream(), SWITCH_OFF)?
            } else {
                IdempotencyKey::for_item(process.stream(), SWITCH_OFF, request_id)?
            };
            process.record(NightLightEvent::SwitchOffRequested(SwitchOffRequested {
                request_id,
            }))?;
            let command = LampCommand::SwitchOff(SwitchOff { lamp_id });
            let sent = if DEFECT == SENDS_BEFORE_SAVING {
                let sent = port.send::<Lamp>(command, &key).await?;
                port.save(&mut process).await?;
                sent
            } else {
                port.save(&mut process).await?;
                port.send::<Lamp>(command, &key).await?
            };
            if let Some(copy) = stale_copy.as_mut() {
                copy.record(NightLightEvent::SwitchOffRequested(SwitchOffRequested {
                    request_id,
                }))?;
                port.save(copy).await?;
            }
            match sent {
                Sent::Accepted => Ok(()),
                Sent::Rejected { message } => Err(NightLightError::Refused { message }),
            }
        }
    }

    /// A future that is not ready the first time it is polled, as anything waiting on a timer, a
    /// socket or a lock would be.
    struct YieldOnce(bool);

    impl Future for YieldOnce {
        type Output = ();

        fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<()> {
            if self.0 {
                return Poll::Ready(());
            }
            self.0 = true;
            context.waker().wake_by_ref();
            Poll::Pending
        }
    }
}
