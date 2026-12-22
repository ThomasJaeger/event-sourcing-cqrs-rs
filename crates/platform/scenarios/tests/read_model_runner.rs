//! The read-model runner's own tests. Each one breaks a correct read-model specification in one
//! place, or wires one defect into a small read model, and checks that the runner names the
//! problem. A runner that passes a broken specification lets an agent's mistake through every
//! gate after it.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use std::path::PathBuf;

use projection::{InMemoryProjectionStore, Projection, StoreError};
use scenarios::{ReadModelSummary, Report};
use serde_json::{Value, json};

use doorbells::{DoorbellChange, DoorbellTables, Doorbells, MisreadDoorbells};

const DOORBELL_ID: &str = "5c0f3b2e-8d14-4a7c-9e26-1b7d4f0a3c58";
const TENANT: &str = "3c9e5a71-0d2f-4b86-9e13-a7c4f2d8b650";
const DEFAULT_TENANT: &str = "00000000-0000-0000-0000-000000000001";

const INSTALLING: &str = "installing a doorbell lists it with no rings";
const RINGING: &str = "a ring adds its seconds and records when it rang";
const RINGING_AGAIN: &str = "a ring delivered again changes nothing";
const PASSING_BY: &str = "an event the read model does not read passes by";
const OVERFLOWING: &str = "a ring that overflows the total fails and leaves nothing";
const ANOTHER_TENANT: &str = "another tenant's doorbell is a row of its own";
const ANOTHER_TENANT_RINGS: &str = "a ring in another tenant tells that tenant's readers";

fn specification() -> Value {
    json!({
        "read_model": "doorbells",
        "defaults": { "occurred_utc": "2026-03-14T10:00:00Z" },
        "rules": [
            { "id": "installing_lists_the_doorbell", "rule": "Installing a doorbell lists it." },
            { "id": "a_ring_adds_its_seconds", "rule": "A ring adds its seconds to the doorbell." },
            { "id": "redelivery_changes_nothing", "rule": "An event at or below the checkpoint changes nothing." },
            { "id": "unhandled_events_pass_by", "rule": "An event the read model does not read moves nothing." },
            { "id": "an_overflowing_total_fails", "rule": "A total beyond NUMERIC(18,4) fails the delivery." }
        ],
        "scenarios": [
            {
                "name": INSTALLING,
                "rule": "installing_lists_the_doorbell",
                "when": installed(1),
                "then": { "checkpoint": 1, "rows": { "test.doorbells": [installed_row(DEFAULT_TENANT)] } }
            },
            {
                "name": RINGING,
                "rule": "a_ring_adds_its_seconds",
                "given": [installed(1)],
                "when": rang(2, "2.5"),
                "then": rang_rows(2, true)
            },
            {
                "name": RINGING_AGAIN,
                "rule": "redelivery_changes_nothing",
                "given": [installed(1), rang(2, "2.5")],
                "when": rang(2, "2.5"),
                "then": rang_rows(2, false)
            },
            {
                "name": PASSING_BY,
                "rule": "unhandled_events_pass_by",
                "when": { "position": 1, "event": "DoorbellPainted", "data": {} },
                "then": { "checkpoint": null }
            },
            {
                "name": OVERFLOWING,
                "rule": "an_overflowing_total_fails",
                "given": [installed(1)],
                "when": rang(2, "100000000000000"),
                "then": {
                    "fails": true,
                    "checkpoint": 1,
                    "rows": { "test.doorbells": [installed_row(DEFAULT_TENANT)] }
                }
            },
            {
                "name": ANOTHER_TENANT,
                "rule": "installing_lists_the_doorbell",
                "when": {
                    "position": 1,
                    "event": "DoorbellInstalled",
                    "tenant": TENANT,
                    "data": { "doorbell_id": DOORBELL_ID, "door": "Front" }
                },
                "then": { "checkpoint": 1, "rows": { "test.doorbells": [installed_row(TENANT)] } }
            },
            {
                "name": ANOTHER_TENANT_RINGS,
                "rule": "a_ring_adds_its_seconds",
                "given": [in_tenant(installed(1))],
                "when": in_tenant(rang(2, "1")),
                "then": {
                    "checkpoint": 2,
                    "rows": {
                        "test.doorbells": [{
                            "tenant_id": TENANT,
                            "doorbell_id": DOORBELL_ID,
                            "door": "Front",
                            "installed_utc": "2026-03-14T10:00:00Z",
                            "rung_seconds": "1.0000",
                            "last_rung_utc": "2026-03-14T10:05:00.123456Z"
                        }],
                        "test.rings": [{
                            "tenant_id": TENANT,
                            "doorbell_id": DOORBELL_ID,
                            "rung_utc": "2026-03-14T10:05:00.123456Z",
                            "seconds": "1.0000"
                        }]
                    },
                    "notification": {
                        "projection_name": "doorbells",
                        "resource_id": DOORBELL_ID,
                        "event_name": "DoorbellRang",
                        "widgets": [],
                        "tenant": TENANT
                    }
                }
            }
        ]
    })
}

fn in_tenant(mut delivery: Value) -> Value {
    delivery["tenant"] = json!(TENANT);
    delivery
}

fn installed(position: i64) -> Value {
    json!({
        "position": position,
        "event": "DoorbellInstalled",
        "data": { "doorbell_id": DOORBELL_ID, "door": "Front" }
    })
}

fn rang(position: i64, seconds: &str) -> Value {
    json!({
        "position": position,
        "event": "DoorbellRang",
        "occurred_utc": "2026-03-14T10:05:00.1234567Z",
        "data": { "doorbell_id": DOORBELL_ID, "seconds": seconds }
    })
}

fn installed_row(tenant: &str) -> Value {
    json!({
        "tenant_id": tenant,
        "doorbell_id": DOORBELL_ID,
        "door": "Front",
        "installed_utc": "2026-03-14T10:00:00Z",
        "rung_seconds": "0.0000",
        "last_rung_utc": null
    })
}

fn rang_rows(checkpoint: i64, notified: bool) -> Value {
    let mut then = json!({
        "checkpoint": checkpoint,
        "rows": {
            "test.doorbells": [{
                "tenant_id": DEFAULT_TENANT,
                "doorbell_id": DOORBELL_ID,
                "door": "Front",
                "installed_utc": "2026-03-14T10:00:00Z",
                "rung_seconds": "2.5000",
                "last_rung_utc": "2026-03-14T10:05:00.123456Z"
            }],
            "test.rings": [{
                "tenant_id": DEFAULT_TENANT,
                "doorbell_id": DOORBELL_ID,
                "rung_utc": "2026-03-14T10:05:00.123456Z",
                "seconds": "2.5000"
            }]
        }
    });
    if notified {
        then["notification"] = rang_notification();
    }
    then
}

fn rang_notification() -> Value {
    json!({
        "projection_name": "doorbells",
        "resource_id": DOORBELL_ID,
        "event_name": "DoorbellRang",
        "widgets": [],
        "tenant": DEFAULT_TENANT
    })
}

fn scenario<'a>(specification: &'a mut Value, name: &str) -> &'a mut Value {
    specification["scenarios"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|scenario| scenario["name"] == name)
        .unwrap_or_else(|| panic!("no scenario named '{name}'"))
}

fn without_scenarios(specification: &mut Value, names: &[&str]) {
    specification["scenarios"]
        .as_array_mut()
        .unwrap()
        .retain(|scenario| !names.iter().any(|name| scenario["name"] == *name));
}

// The runner reads files, the way a read-model crate's test calls it. Each test writes its own
// file under Cargo's scratch directory for integration tests and removes it before asserting.
async fn run_text<P>(file: &str, text: &str) -> Result<ReadModelSummary, Report>
where
    P: Projection<Change = DoorbellChange>,
{
    let path = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("{file}-{}.scenarios.json", std::process::id()));
    std::fs::write(&path, text).unwrap();
    let result = scenarios::verify_read_model::<P, _, _, _>(&path, || async {
        Ok(InMemoryProjectionStore::<P, DoorbellTables>::new())
    })
    .await;
    std::fs::remove_file(&path).unwrap();
    result
}

async fn run(file: &str, specification: &Value) -> Result<ReadModelSummary, Report> {
    run_text::<Doorbells>(file, &serde_json::to_string_pretty(specification).unwrap()).await
}

async fn problems(file: &str, specification: &Value) -> Vec<String> {
    match run(file, specification).await {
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

#[tokio::test]
async fn a_sound_specification_passes() {
    let summary = run("sound", &specification()).await.unwrap();
    assert_eq!(
        summary,
        ReadModelSummary {
            scenarios: 7,
            rules: 5
        }
    );
}

#[tokio::test]
async fn a_file_for_another_read_model_is_refused() {
    let mut specification = specification();
    specification["read_model"] = json!("door-chimes");
    let problems = problems("another-read-model", &specification).await;
    assert_reported(
        &problems,
        "the file specifies 'door-chimes' but is being run against 'doorbells'",
    );
}

#[tokio::test]
async fn a_wrong_checkpoint_is_named() {
    let mut specification = specification();
    scenario(&mut specification, RINGING)["then"]["checkpoint"] = json!(1);
    let problems = problems("wrong-checkpoint", &specification).await;
    assert_reported(
        &problems,
        &format!("scenario '{RINGING}': the checkpoint is 2 but the specification says 1"),
    );
}

#[tokio::test]
async fn a_checkpoint_written_where_none_was_applied_is_named() {
    let mut specification = specification();
    scenario(&mut specification, PASSING_BY)["then"]["checkpoint"] = json!(1);
    let problems = problems("checkpoint-after-unhandled", &specification).await;
    assert_reported(
        &problems,
        &format!("scenario '{PASSING_BY}': the checkpoint is null but the specification says 1"),
    );
}

#[tokio::test]
async fn a_checkpoint_left_out_is_refused() {
    let mut specification = specification();
    scenario(&mut specification, PASSING_BY)["then"] = json!({});
    let problems = problems("no-checkpoint", &specification).await;
    assert_reported(&problems, "missing field `checkpoint`");
}

#[tokio::test]
async fn a_wrong_column_is_named_with_both_listings() {
    let mut specification = specification();
    scenario(&mut specification, INSTALLING)["then"]["rows"]["test.doorbells"][0]["door"] =
        json!("Back");
    let problems = problems("wrong-column", &specification).await;
    assert_reported(&problems, "rows differ from [0]");
    assert_reported(&problems, r#""door":"Back""#);
    assert_reported(&problems, r#""door":"Front""#);
}

#[tokio::test]
async fn a_column_is_compared_as_the_text_a_reader_sees() {
    let mut specification = specification();
    scenario(&mut specification, RINGING)["then"]["rows"]["test.rings"][0]["seconds"] =
        json!("2.5");
    let problems = problems("column-text", &specification).await;
    assert_reported(&problems, "rows differ from [1]");
}

#[tokio::test]
async fn rows_are_compared_in_key_order() {
    let mut specification = specification();
    let two_tenants = scenario(&mut specification, ANOTHER_TENANT);
    two_tenants["given"] = json!([installed(1)]);
    two_tenants["when"]["position"] = json!(2);
    two_tenants["then"] = json!({
        "checkpoint": 2,
        "rows": { "test.doorbells": [installed_row(DEFAULT_TENANT), installed_row(TENANT)] }
    });
    run("key-order", &specification).await.unwrap();

    scenario(&mut specification, ANOTHER_TENANT)["then"]["rows"]["test.doorbells"] =
        json!([installed_row(TENANT), installed_row(DEFAULT_TENANT)]);
    let problems = problems("key-order-swapped", &specification).await;
    assert_reported(
        &problems,
        &format!("scenario '{ANOTHER_TENANT}': rows differ from [0]"),
    );
}

#[tokio::test]
async fn a_table_the_read_model_does_not_have_is_named() {
    let mut specification = specification();
    scenario(&mut specification, INSTALLING)["then"]["rows"]["test.chimes"] = json!([]);
    let problems = problems("unknown-table", &specification).await;
    assert_reported(
        &problems,
        "then.rows names test.chimes, which the read model does not have; its tables are \
         test.doorbells, test.rings",
    );
}

#[tokio::test]
async fn a_table_left_out_must_be_empty() {
    let mut specification = specification();
    scenario(&mut specification, RINGING)["then"]["rows"]
        .as_object_mut()
        .unwrap()
        .remove("test.rings");
    let problems = problems("table-left-out", &specification).await;
    assert_reported(
        &problems,
        &format!("scenario '{RINGING}': rows differ from [1]"),
    );
}

#[tokio::test]
async fn a_notification_the_specification_leaves_out_is_named() {
    let mut specification = specification();
    scenario(&mut specification, RINGING)["then"]
        .as_object_mut()
        .unwrap()
        .remove("notification");
    let problems = problems("notification-left-out", &specification).await;
    assert_reported(
        &problems,
        &format!(
            "scenario '{RINGING}': the delivery published\n      {{\"event_name\":\"DoorbellRang\""
        ),
    );
    assert_reported(&problems, "but the specification says\n      nothing");
}

#[tokio::test]
async fn a_notification_never_published_is_named() {
    let mut specification = specification();
    scenario(&mut specification, INSTALLING)["then"]["notification"] = rang_notification();
    let problems = problems("notification-unpublished", &specification).await;
    assert_reported(
        &problems,
        &format!("scenario '{INSTALLING}': the delivery published\n      nothing"),
    );
}

#[tokio::test]
async fn a_skipped_delivery_publishes_nothing() {
    let mut specification = specification();
    scenario(&mut specification, RINGING_AGAIN)["then"]["notification"] = rang_notification();
    let problems = problems("skipped-notification", &specification).await;
    assert_reported(
        &problems,
        &format!("scenario '{RINGING_AGAIN}': the delivery published\n      nothing"),
    );
}

#[tokio::test]
async fn a_notification_compares_whole() {
    for (field, value) in [
        ("projection_name", json!("door-chimes")),
        ("resource_id", json!(TENANT)),
        ("event_name", json!("DoorbellInstalled")),
        ("widgets", json!(["rings"])),
        ("tenant", json!(TENANT)),
    ] {
        let mut specification = specification();
        scenario(&mut specification, RINGING)["then"]["notification"][field] = value;
        let problems = problems("notification-field", &specification).await;
        assert_reported(
            &problems,
            &format!("scenario '{RINGING}': the delivery published"),
        );
    }
}

#[tokio::test]
async fn a_delivery_that_fails_unexpectedly_is_named() {
    let mut specification = specification();
    scenario(&mut specification, OVERFLOWING)["then"]
        .as_object_mut()
        .unwrap()
        .remove("fails");
    let problems = problems("unexpected-failure", &specification).await;
    assert_reported(
        &problems,
        &format!(
            "scenario '{OVERFLOWING}': the delivery failed: projection doorbells could not apply \
             the event at position 2: 100000000000000 does not fit a NUMERIC(18,4) column"
        ),
    );
}

#[tokio::test]
async fn a_delivery_expected_to_fail_that_succeeds_is_named() {
    let mut specification = specification();
    scenario(&mut specification, RINGING)["then"]["fails"] = json!(true);
    let problems = problems("expected-failure", &specification).await;
    assert_reported(
        &problems,
        &format!("scenario '{RINGING}': expected the delivery to fail, but it succeeded"),
    );
}

#[tokio::test]
async fn a_given_delivery_that_fails_is_named() {
    let mut specification = specification();
    let overflowing = scenario(&mut specification, OVERFLOWING);
    overflowing["given"] = json!([installed(1), rang(2, "100000000000000")]);
    overflowing["when"] = rang(3, "1");
    let problems = problems("failing-given", &specification).await;
    assert_reported(
        &problems,
        &format!("scenario '{OVERFLOWING}': given[1] failed: projection doorbells could not apply"),
    );
}

#[tokio::test]
async fn a_position_before_the_log_is_refused() {
    let mut specification = specification();
    scenario(&mut specification, INSTALLING)["when"]["position"] = json!(0);
    let problems = problems("position-zero", &specification).await;
    assert_reported(
        &problems,
        &format!("scenario '{INSTALLING}': when: position 0 is before the log's first, 1"),
    );
}

#[tokio::test]
async fn the_when_delivery_arrives_at_its_own_position() {
    // Delivered below the checkpoint, a different ring changes nothing at all.
    let mut specification = specification();
    scenario(&mut specification, RINGING_AGAIN)["when"] = rang(1, "4");
    run("below-checkpoint", &specification).await.unwrap();
}

#[tokio::test]
async fn every_handled_event_needs_a_scenario_that_writes_its_change() {
    // The redelivery and the overflow still deliver a ring as their when, but neither writes it.
    let mut specification = specification();
    without_scenarios(&mut specification, &[RINGING, ANOTHER_TENANT_RINGS]);
    let problems = problems("ring-unwritten", &specification).await;
    assert_reported(
        &problems,
        "no passing scenario delivers 'DoorbellRang' and writes its change",
    );
}

#[tokio::test]
async fn an_event_list_the_codec_does_not_know_is_named() {
    let text = serde_json::to_string_pretty(&specification()).unwrap();
    let report = run_text::<MisreadDoorbells>("misread", &text)
        .await
        .unwrap_err();
    assert_reported(
        report.problems(),
        "ProjectedEvent::EVENT_TYPES lists 'DoorbellRung' but ProjectedEvent::current_version \
         does not know it",
    );
}

#[tokio::test]
async fn a_column_written_twice_in_one_row_is_refused() {
    let text = serde_json::to_string_pretty(&specification())
        .unwrap()
        .replacen(
            r#""door": "Front","#,
            r#""door": "Front", "door": "Back","#,
            1,
        );
    let report = run_text::<Doorbells>("duplicate-column", &text)
        .await
        .unwrap_err();
    assert_reported(report.problems(), "key 'door' appears twice");
}

#[tokio::test]
async fn an_unknown_field_is_refused() {
    let mut specification = specification();
    scenario(&mut specification, INSTALLING)["then"]["applied"] = json!("written");
    let problems = problems("unknown-field", &specification).await;
    assert_reported(&problems, "unknown field `applied`");
}

#[tokio::test]
async fn names_and_rules_are_checked() {
    let mut specification = specification();
    scenario(&mut specification, ANOTHER_TENANT)["name"] = json!(INSTALLING);
    specification["rules"]
        .as_array_mut()
        .unwrap()
        .push(json!({ "id": "bells_never_ring_twice", "rule": "Unused." }));
    let problems = problems("names-and-rules", &specification).await;
    assert_reported(
        &problems,
        &format!("scenario name '{INSTALLING}' is used twice"),
    );
    assert_reported(
        &problems,
        "rule 'bells_never_ring_twice' has no scenario demonstrating it",
    );
}

#[tokio::test]
async fn a_store_that_cannot_start_empty_is_named() {
    let path = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("no-store-{}.scenarios.json", std::process::id()));
    std::fs::write(&path, serde_json::to_string(&specification()).unwrap()).unwrap();
    let result = scenarios::verify_read_model::<
        Doorbells,
        InMemoryProjectionStore<Doorbells, DoorbellTables>,
        _,
        _,
    >(&path, || async {
        Err(StoreError::from(
            Box::new(std::io::Error::other("the database is down")) as kernel::BoxError,
        ))
    })
    .await;
    std::fs::remove_file(&path).unwrap();
    assert_reported(
        result.unwrap_err().problems(),
        &format!(
            "scenario '{INSTALLING}': could not start from an empty store: the database is down"
        ),
    );
}

/// A small read model: doorbells, how long each has rung in total, and every ring.
mod doorbells {
    use std::collections::BTreeMap;

    use kernel::{CodecError, TenantId, Timestamp};
    use projection::columns::{self, ColumnError};
    use projection::{Delivery, Notification, ProjectedEvent, Projection, Row, Rows};
    use rust_decimal::Decimal;
    use serde::{Deserialize, Deserializer};
    use uuid::Uuid;

    #[derive(Debug, Deserialize)]
    pub(crate) struct DoorbellInstalled {
        doorbell_id: Uuid,
        door: String,
    }

    #[derive(Debug, Deserialize)]
    pub(crate) struct DoorbellRang {
        doorbell_id: Uuid,
        #[serde(deserialize_with = "decimal_text")]
        seconds: Decimal,
    }

    // Amounts travel as JSON strings, as Money's do on the wire.
    fn decimal_text<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Decimal, D::Error> {
        let text = String::deserialize(deserializer)?;
        text.parse().map_err(serde::de::Error::custom)
    }

    #[derive(Debug)]
    pub(crate) enum DoorbellEvent {
        Installed(DoorbellInstalled),
        Rang(DoorbellRang),
    }

    fn read<T: for<'de> Deserialize<'de>>(
        event_type: &str,
        version: u16,
        payload: &str,
    ) -> Result<T, CodecError> {
        serde_json::from_str(payload).map_err(|source| CodecError::MalformedPayload {
            event_type: event_type.to_owned(),
            version,
            source,
        })
    }

    impl ProjectedEvent for DoorbellEvent {
        const EVENT_TYPES: &'static [&'static str] = &["DoorbellInstalled", "DoorbellRang"];

        fn current_version(event_type: &str) -> Option<u16> {
            Self::EVENT_TYPES.contains(&event_type).then_some(1)
        }

        fn from_event(event_type: &str, version: u16, payload: &str) -> Result<Self, CodecError> {
            match (event_type, version) {
                ("DoorbellInstalled", 1) => read(event_type, version, payload).map(Self::Installed),
                ("DoorbellRang", 1) => read(event_type, version, payload).map(Self::Rang),
                ("DoorbellInstalled" | "DoorbellRang", _) => {
                    Err(CodecError::UnknownSchemaVersion {
                        event_type: event_type.to_owned(),
                        version,
                    })
                }
                _ => Err(CodecError::UnknownEventType {
                    event_type: event_type.to_owned(),
                }),
            }
        }

        fn event_type(&self) -> &'static str {
            match self {
                Self::Installed(_) => "DoorbellInstalled",
                Self::Rang(_) => "DoorbellRang",
            }
        }
    }

    #[derive(Debug, PartialEq)]
    pub(crate) enum DoorbellChange {
        Install {
            doorbell_id: Uuid,
            door: String,
            installed_utc: Timestamp,
        },
        Ring {
            doorbell_id: Uuid,
            seconds: Decimal,
            rung_utc: Timestamp,
        },
    }

    fn change(event: DoorbellEvent, delivery: &Delivery) -> DoorbellChange {
        match event {
            DoorbellEvent::Installed(installed) => DoorbellChange::Install {
                doorbell_id: installed.doorbell_id,
                door: installed.door,
                installed_utc: delivery.occurred_utc,
            },
            DoorbellEvent::Rang(rang) => DoorbellChange::Ring {
                doorbell_id: rang.doorbell_id,
                seconds: rang.seconds,
                rung_utc: delivery.occurred_utc,
            },
        }
    }

    pub(crate) struct Doorbells;

    impl Projection for Doorbells {
        const NAME: &'static str = "doorbells";
        type Event = DoorbellEvent;
        type Change = DoorbellChange;

        fn project(event: DoorbellEvent, delivery: &Delivery) -> DoorbellChange {
            change(event, delivery)
        }
    }

    /// Lists an event its codec does not know, as a typo in a hand-written list would.
    #[derive(Debug)]
    pub(crate) struct MisreadEvent(DoorbellEvent);

    impl ProjectedEvent for MisreadEvent {
        const EVENT_TYPES: &'static [&'static str] =
            &["DoorbellInstalled", "DoorbellRang", "DoorbellRung"];

        fn current_version(event_type: &str) -> Option<u16> {
            DoorbellEvent::current_version(event_type)
        }

        fn from_event(event_type: &str, version: u16, payload: &str) -> Result<Self, CodecError> {
            DoorbellEvent::from_event(event_type, version, payload).map(Self)
        }

        fn event_type(&self) -> &'static str {
            self.0.event_type()
        }
    }

    pub(crate) struct MisreadDoorbells;

    impl Projection for MisreadDoorbells {
        const NAME: &'static str = "doorbells";
        type Event = MisreadEvent;
        type Change = DoorbellChange;

        fn project(event: MisreadEvent, delivery: &Delivery) -> DoorbellChange {
            change(event.0, delivery)
        }
    }

    struct Doorbell {
        door: String,
        installed_utc: Timestamp,
        rung_seconds: Decimal,
        last_rung_utc: Option<Timestamp>,
    }

    /// The tables as their SQL would keep them: a doorbell installed twice keeps its first row,
    /// a ring for a doorbell never installed is still a ring, and a total that overflows its
    /// `NUMERIC(18,4)` column fails the write and changes nothing.
    #[derive(Default)]
    pub(crate) struct DoorbellTables {
        doorbells: BTreeMap<(Uuid, Uuid), Doorbell>,
        rings: BTreeMap<(Uuid, Uuid, Timestamp), Decimal>,
    }

    impl projection::Tables for DoorbellTables {
        type Change = DoorbellChange;

        fn write(
            &mut self,
            tenant: TenantId,
            change: &DoorbellChange,
        ) -> Result<Option<Notification>, ColumnError> {
            match change {
                DoorbellChange::Install {
                    doorbell_id,
                    door,
                    installed_utc,
                } => {
                    self.doorbells
                        .entry((tenant.as_uuid(), *doorbell_id))
                        .or_insert_with(|| Doorbell {
                            door: door.clone(),
                            installed_utc: columns::timestamptz(*installed_utc),
                            rung_seconds: Decimal::new(0, 4),
                            last_rung_utc: None,
                        });
                    Ok(None)
                }
                DoorbellChange::Ring {
                    doorbell_id,
                    seconds,
                    rung_utc,
                } => {
                    let key = (tenant.as_uuid(), *doorbell_id);
                    let rung_utc = columns::timestamptz(*rung_utc);
                    let seconds = columns::numeric_18_4(*seconds)?;
                    let total = match self.doorbells.get(&key) {
                        Some(doorbell) => {
                            Some(columns::numeric_18_4(doorbell.rung_seconds + seconds)?)
                        }
                        None => None,
                    };
                    self.rings
                        .entry((key.0, key.1, rung_utc))
                        .or_insert(seconds);
                    // Only a ring of an installed doorbell changes what its page shows.
                    let (Some(doorbell), Some(total)) = (self.doorbells.get_mut(&key), total)
                    else {
                        return Ok(None);
                    };
                    doorbell.rung_seconds = total;
                    doorbell.last_rung_utc = Some(rung_utc);
                    Ok(Some(Notification {
                        resource_id: doorbell_id.to_string(),
                        event_name: "DoorbellRang",
                    }))
                }
            }
        }

        fn rows(&self) -> Rows {
            let doorbells = self
                .doorbells
                .iter()
                .map(|((tenant, doorbell_id), doorbell)| {
                    let mut row = Row::new();
                    row.insert("tenant_id".to_owned(), columns::uuid_text(*tenant));
                    row.insert("doorbell_id".to_owned(), columns::uuid_text(*doorbell_id));
                    row.insert("door".to_owned(), doorbell.door.clone().into());
                    row.insert(
                        "installed_utc".to_owned(),
                        columns::instant_text(doorbell.installed_utc),
                    );
                    row.insert(
                        "rung_seconds".to_owned(),
                        columns::numeric_text(doorbell.rung_seconds),
                    );
                    row.insert(
                        "last_rung_utc".to_owned(),
                        columns::nullable(doorbell.last_rung_utc.map(columns::instant_text)),
                    );
                    row
                })
                .collect();
            let rings = self
                .rings
                .iter()
                .map(|((tenant, doorbell_id, rung_utc), seconds)| {
                    let mut row = Row::new();
                    row.insert("tenant_id".to_owned(), columns::uuid_text(*tenant));
                    row.insert("doorbell_id".to_owned(), columns::uuid_text(*doorbell_id));
                    row.insert("rung_utc".to_owned(), columns::instant_text(*rung_utc));
                    row.insert("seconds".to_owned(), columns::numeric_text(*seconds));
                    row
                })
                .collect();
            Rows::from([
                ("test.doorbells".to_owned(), doorbells),
                ("test.rings".to_owned(), rings),
            ])
        }
    }
}
