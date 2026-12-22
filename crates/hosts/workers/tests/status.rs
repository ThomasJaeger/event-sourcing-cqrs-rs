//! `workers --status` reports `specs/workers/status.scenarios.json` on PostgreSQL, as the C#
//! replay holds C#'s readers and `WorkerHealth` to the same file, and on SQL Server, whose report
//! differs in the source it names alone. Each scenario's rows are seeded with the replay's
//! statements and read at the scenario's observation. The report must be the
//! expected one written without its spaces, byte for byte, so member order, number forms and
//! escaping all count, and the exit code must be the expected one.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use std::collections::BTreeSet;

use event_store_sqlserver::{Session, SqlServerPool};
use kernel::{Clock, Timestamp};
use postgres_testing::TestDatabase;
use serde::{Deserialize, Deserializer};
use serde_json::value::RawValue;
use sqlserver_testing::TestDatabases;
use sqlx::postgres::PgPool;
use tiberius::ToSql;
use workers::status::{self, AlertAfter, Lanes};

const SPEC: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../../specs/workers/status.scenarios.json"
));

// The C# replay's statements (tools/csharp-scenario-replay/StatusReplay.cs), so both editions
// read the same rows. Every column a scenario leaves out gets a value no rule reads.
const CLEAR: &str = "TRUNCATE event_store.outbox, event_store.outbox_quarantine, \
                     event_store.delayed_commands, event_store.delayed_commands_quarantine, \
                     read_models.projection_checkpoints";

// An event can record a business fact far older than its append (migration 0032), so every row's
// event occurred decades before the row was enqueued. A reader that aged the head from the event
// would misreport every scenario that has a head.
const INSERT_OUTBOX: &str = "\
    INSERT INTO event_store.outbox \
        (event_id, event_type, payload, metadata, occurred_utc, global_position, enqueued_utc, \
         sent_utc, attempt_count, next_attempt_at) \
    VALUES (gen_random_uuid(), 'OrderPlaced', '{}', '{}', '2001-01-01T00:00:00Z', $2, $1::timestamptz, \
            $3::timestamptz, $4, $5::timestamptz)";

const INSERT_OUTBOX_QUARANTINE: &str = "\
    INSERT INTO event_store.outbox_quarantine \
        (outbox_id, event_id, event_type, payload, metadata, occurred_utc, attempt_count, final_error) \
    SELECT n, gen_random_uuid(), 'OrderPlaced', '{}', '{}', '2026-03-14T09:00:00Z', 5, 'status scenario' \
    FROM generate_series(1, $1) AS n";

const INSERT_DELAYED_COMMAND: &str = "\
    INSERT INTO event_store.delayed_commands \
        (fire_at_utc, command_type, command_payload, correlation_id, causation_id, actor_id, \
         service_name, idempotency_key, scheduled_by_stream_id, scheduled_by_step, \
         dispatched_at_utc, cancelled_at_utc) \
    VALUES ($1::timestamptz, 'CancelOrder', '{}', gen_random_uuid(), gen_random_uuid(), \
            gen_random_uuid(), 'status-scenario', gen_random_uuid()::text, 'status-scenario', \
            'status-scenario', $2::timestamptz, $3::timestamptz)";

const INSERT_DELAYED_COMMAND_QUARANTINE: &str = "\
    INSERT INTO event_store.delayed_commands_quarantine \
        (delayed_command_id, fire_at_utc, command_type, command_payload, correlation_id, \
         causation_id, actor_id, service_name, idempotency_key, scheduled_by_stream_id, \
         scheduled_by_step, attempt_count, final_error) \
    SELECT n, '2026-03-14T09:00:00Z', 'CancelOrder', '{}', gen_random_uuid(), gen_random_uuid(), \
           gen_random_uuid(), 'status-scenario', gen_random_uuid()::text, 'status-scenario', \
           'status-scenario', 5, 'status scenario' \
    FROM generate_series(1, $1) AS n";

const INSERT_CHECKPOINT: &str = "\
    INSERT INTO read_models.projection_checkpoints (projection_name, position, last_success_utc) \
    VALUES ($1, $2, $3::timestamptz)";

// The same rows on SQL Server, in its own words.
const SQLSERVER_CLEAR: &str = "DELETE event_store.outbox; DELETE event_store.outbox_quarantine; \
                               DELETE event_store.delayed_commands; \
                               DELETE event_store.delayed_commands_quarantine";

const SQLSERVER_INSERT_OUTBOX: &str = "\
    INSERT INTO event_store.outbox \
        (event_id, event_type, event_version, payload, metadata, occurred_utc, global_position, \
         enqueued_utc, sent_utc, attempt_count, next_attempt_at) \
    VALUES (NEWID(), 'OrderPlaced', 1, '{}', '{}', '2001-01-01T00:00:00Z', @P2, \
            CONVERT(DATETIMEOFFSET, @P1), CONVERT(DATETIMEOFFSET, @P3), @P4, \
            CONVERT(DATETIMEOFFSET, @P5))";

const SQLSERVER_INSERT_OUTBOX_QUARANTINE: &str = "\
    INSERT INTO event_store.outbox_quarantine \
        (outbox_id, event_id, event_type, event_version, payload, metadata, occurred_utc, \
         attempt_count, final_error) \
    SELECT TOP (@P1) ROW_NUMBER() OVER (ORDER BY object_id), NEWID(), 'OrderPlaced', 1, '{}', '{}', \
           '2026-03-14T09:00:00Z', 5, 'status scenario' \
    FROM sys.all_objects";

const SQLSERVER_INSERT_DELAYED_COMMAND: &str = "\
    INSERT INTO event_store.delayed_commands \
        (tenant_id, fire_at_utc, command_type, command_payload, correlation_id, causation_id, \
         actor_id, service_name, idempotency_key, scheduled_by_stream_id, scheduled_by_step, \
         dispatched_at_utc, cancelled_at_utc) \
    VALUES (NEWID(), CONVERT(DATETIMEOFFSET, @P1), 'CancelOrder', '{}', NEWID(), NEWID(), NEWID(), \
            'status-scenario', CONVERT(VARCHAR(36), NEWID()), 'status-scenario', 'status-scenario', \
            CONVERT(DATETIMEOFFSET, @P2), CONVERT(DATETIMEOFFSET, @P3))";

const SQLSERVER_INSERT_DELAYED_COMMAND_QUARANTINE: &str = "\
    INSERT INTO event_store.delayed_commands_quarantine \
        (delayed_command_id, tenant_id, fire_at_utc, command_type, command_payload, \
         correlation_id, causation_id, actor_id, service_name, idempotency_key, \
         scheduled_by_stream_id, scheduled_by_step, attempt_count, final_error) \
    SELECT TOP (@P1) ROW_NUMBER() OVER (ORDER BY object_id), NEWID(), '2026-03-14T09:00:00Z', \
           'CancelOrder', '{}', NEWID(), NEWID(), NEWID(), 'status-scenario', \
           CONVERT(VARCHAR(36), NEWID()), 'status-scenario', 'status-scenario', 5, 'status scenario' \
    FROM sys.all_objects";

#[tokio::test(flavor = "multi_thread")]
async fn the_status_reports_every_scenario_in_the_spec_on_sql_server() {
    let spec = spec();
    let databases = TestDatabases::start()
        .await
        .expect("the databases should start");
    let sqlserver = databases.sqlserver().clone();
    let pool = databases.postgres().pool().clone();
    let replayed = tokio::spawn(async move { replay(&spec, &pool, Some(&sqlserver)).await }).await;
    databases.stop().await.expect("the databases should stop");
    judge(replayed);
}

fn spec() -> Spec {
    let spec: Spec = serde_json::from_str(SPEC).unwrap();
    assert_eq!(spec.report, "worker-status");
    let problems = spec.problems();
    assert!(problems.is_empty(), "{}", problems.join("\n"));
    spec
}

#[tokio::test(flavor = "multi_thread")]
async fn the_status_reports_every_scenario_in_the_spec() {
    let spec = spec();
    let database = TestDatabase::start()
        .await
        .expect("PostgreSQL should start");
    let pool = database.pool().clone();
    let replayed = tokio::spawn(async move { replay(&spec, &pool, None).await }).await;
    database.stop().await.expect("PostgreSQL should stop");
    judge(replayed);
}

fn judge(replayed: Result<(usize, Vec<String>), tokio::task::JoinError>) {
    let (judged, failures) = match replayed {
        Ok(outcome) => outcome,
        Err(failure) if failure.is_panic() => std::panic::resume_unwind(failure.into_panic()),
        Err(failure) => panic!("{failure}"),
    };

    assert!(
        failures.is_empty(),
        "{} of {judged} scenarios failed:\n\n{}",
        failures.len(),
        failures.join("\n\n")
    );
    assert_eq!(judged, 16, "every scenario is judged");
}

#[test]
fn the_expected_report_loses_only_the_spaces_between_tokens() {
    assert_eq!(
        minified(r#"{ "a": "b c", "d": [1, 2.50], "e": "\" x" }"#),
        r#"{"a":"b c","d":[1,2.50],"e":"\" x"}"#
    );
}

/// Replays every scenario, the event store's rows in `sqlserver` when there is one and in
/// PostgreSQL when there is not.
async fn replay(
    spec: &Spec,
    pool: &PgPool,
    sqlserver: Option<&SqlServerPool>,
) -> (usize, Vec<String>) {
    let clock = Fixed(spec.defaults.observed_utc);
    let mut failures = Vec::new();
    for scenario in &spec.scenarios {
        let mut session = match sqlserver {
            Some(sqlserver) => Some(sqlserver.acquire().await.unwrap()),
            None => None,
        };
        seed(pool, session.as_mut(), &scenario.given).await;
        let alert_after = scenario
            .given
            .alert_after_seconds
            .as_deref()
            .map_or(Some(AlertAfter::DEFAULT), AlertAfter::parse)
            .expect("the scenario's threshold should read");
        let mut connection = pool.acquire().await.unwrap();
        let lanes = match &mut session {
            Some(session) => Lanes::SqlServer(session),
            None => Lanes::Postgres,
        };
        let health = status::read(&mut connection, lanes, alert_after, &clock)
            .await
            .unwrap();
        let report = health.to_json().unwrap();
        let mut expected = minified(scenario.then.report.get());
        if let Some(session) = session {
            session.release();
            assert!(expected.contains(POSTGRES_SOURCE), "{expected}");
            expected = expected.replace(POSTGRES_SOURCE, SQLSERVER_SOURCE);
        }
        if report != expected || health.exit_code() != scenario.then.exit_code {
            failures.push(format!(
                "{}\n  exit:     {}, expected {}\n  report:   {report}\n  expected: {expected}\n  {}",
                scenario.name,
                health.exit_code(),
                scenario.then.exit_code,
                first_difference(&report, &expected),
            ));
        }
    }
    (spec.scenarios.len(), failures)
}

// What the report calls the feed, C#'s names for them.
const POSTGRES_SOURCE: &str = r#""source":"PostgreSQL outbox""#;
const SQLSERVER_SOURCE: &str = r#""source":"SQL Server outbox""#;

async fn seed(pool: &PgPool, sqlserver: Option<&mut Session>, given: &Given) {
    sqlx::query(CLEAR).execute(pool).await.unwrap();
    match sqlserver {
        Some(session) => seed_sqlserver_lanes(session, given).await,
        None => seed_postgres_lanes(pool, given).await,
    }
    for row in &given.checkpoints {
        sqlx::query(INSERT_CHECKPOINT)
            .bind(&row.projection_name)
            .bind(row.position)
            .bind(row.last_success_utc.as_deref())
            .execute(pool)
            .await
            .unwrap();
    }
}

async fn seed_sqlserver_lanes(session: &mut Session, given: &Given) {
    run(session, SQLSERVER_CLEAR, &[]).await;
    for row in &given.outbox {
        run(
            session,
            SQLSERVER_INSERT_OUTBOX,
            &[
                &row.enqueued_utc.as_str(),
                &row.global_position,
                &row.sent_utc.as_deref(),
                &row.attempt_count,
                &row.next_attempt_at.as_deref(),
            ],
        )
        .await;
    }
    if let Some(count) = given.outbox_quarantine {
        run(session, SQLSERVER_INSERT_OUTBOX_QUARANTINE, &[&count]).await;
    }
    for row in &given.delayed_commands {
        run(
            session,
            SQLSERVER_INSERT_DELAYED_COMMAND,
            &[
                &row.fire_at_utc.as_str(),
                &row.dispatched_at_utc.as_deref(),
                &row.cancelled_at_utc.as_deref(),
            ],
        )
        .await;
    }
    if let Some(count) = given.delayed_commands_quarantine {
        run(
            session,
            SQLSERVER_INSERT_DELAYED_COMMAND_QUARANTINE,
            &[&count],
        )
        .await;
    }
}

async fn run(session: &mut Session, sql: &'static str, params: &[&dyn ToSql]) {
    session.client().execute(sql, params).await.unwrap();
}

async fn seed_postgres_lanes(pool: &PgPool, given: &Given) {
    for row in &given.outbox {
        sqlx::query(INSERT_OUTBOX)
            .bind(&row.enqueued_utc)
            .bind(row.global_position)
            .bind(row.sent_utc.as_deref())
            .bind(row.attempt_count)
            .bind(row.next_attempt_at.as_deref())
            .execute(pool)
            .await
            .unwrap();
    }
    if let Some(count) = given.outbox_quarantine {
        sqlx::query(INSERT_OUTBOX_QUARANTINE)
            .bind(count)
            .execute(pool)
            .await
            .unwrap();
    }
    for row in &given.delayed_commands {
        sqlx::query(INSERT_DELAYED_COMMAND)
            .bind(&row.fire_at_utc)
            .bind(row.dispatched_at_utc.as_deref())
            .bind(row.cancelled_at_utc.as_deref())
            .execute(pool)
            .await
            .unwrap();
    }
    if let Some(count) = given.delayed_commands_quarantine {
        sqlx::query(INSERT_DELAYED_COMMAND_QUARANTINE)
            .bind(count)
            .execute(pool)
            .await
            .unwrap();
    }
}

/// JSON without the whitespace between its tokens, the form System.Text.Json and serde_json
/// both write. Text inside a string is left as it is.
fn minified(json: &str) -> String {
    let mut compact = String::with_capacity(json.len());
    let (mut in_string, mut escaped) = (false, false);
    for character in json.chars() {
        if in_string {
            compact.push(character);
            if escaped {
                escaped = false;
            } else if character == '\\' {
                escaped = true;
            } else if character == '"' {
                in_string = false;
            }
        } else if character == '"' {
            in_string = true;
            compact.push(character);
        } else if !character.is_whitespace() {
            compact.push(character);
        }
    }
    compact
}

fn first_difference(report: &str, expected: &str) -> String {
    let at = report
        .bytes()
        .zip(expected.bytes())
        .position(|(left, right)| left != right)
        .unwrap_or(report.len().min(expected.len()));
    let from = at.saturating_sub(30);
    format!(
        "differs at byte {at}: ...{} against ...{}",
        report
            .get(from..)
            .unwrap_or_default()
            .chars()
            .take(60)
            .collect::<String>(),
        expected
            .get(from..)
            .unwrap_or_default()
            .chars()
            .take(60)
            .collect::<String>()
    )
}

/// The observation every scenario is read at.
struct Fixed(Timestamp);

impl Clock for Fixed {
    fn now(&self) -> Timestamp {
        self.0
    }
}

// ---------------------------------------------------------------------------------------------
// The spec
// ---------------------------------------------------------------------------------------------

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Spec {
    report: String,
    #[allow(dead_code, reason = "read so that a file without one fails to load")]
    description: String,
    defaults: Defaults,
    rules: Vec<Rule>,
    scenarios: Vec<Scenario>,
}

impl Spec {
    /// What makes the file itself incomplete: a scenario under a rule it does not declare, a
    /// rule no scenario pins, or two scenarios of one name.
    fn problems(&self) -> Vec<String> {
        let declared: BTreeSet<&str> = self.rules.iter().map(|rule| rule.id.as_str()).collect();
        let pinned: BTreeSet<&str> = self
            .scenarios
            .iter()
            .map(|scenario| scenario.rule.as_str())
            .collect();
        let mut problems: Vec<String> = pinned
            .difference(&declared)
            .map(|rule| format!("a scenario names the undeclared rule {rule}"))
            .chain(
                declared
                    .difference(&pinned)
                    .map(|rule| format!("no scenario pins the rule {rule}")),
            )
            .collect();
        let mut names = BTreeSet::new();
        for scenario in &self.scenarios {
            if !names.insert(scenario.name.as_str()) {
                problems.push(format!("two scenarios are named {:?}", scenario.name));
            }
        }
        problems
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Defaults {
    observed_utc: Timestamp,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Rule {
    id: String,
    #[allow(
        dead_code,
        reason = "read so that a rule without its text fails to load"
    )]
    rule: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Scenario {
    name: String,
    rule: String,
    given: Given,
    then: Then,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Given {
    alert_after_seconds: Option<String>,
    #[serde(default)]
    outbox: Vec<OutboxRow>,
    outbox_quarantine: Option<i32>,
    #[serde(default)]
    delayed_commands: Vec<DelayedCommandRow>,
    delayed_commands_quarantine: Option<i32>,
    #[serde(default)]
    checkpoints: Vec<CheckpointRow>,
}

// A row names every column it seeds, null included, so a misspelled or missing column fails to
// load rather than seed a null.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OutboxRow {
    global_position: i64,
    enqueued_utc: String,
    #[serde(deserialize_with = "nullable")]
    sent_utc: Option<String>,
    attempt_count: i32,
    #[serde(deserialize_with = "nullable")]
    next_attempt_at: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DelayedCommandRow {
    fire_at_utc: String,
    #[serde(deserialize_with = "nullable")]
    dispatched_at_utc: Option<String>,
    #[serde(deserialize_with = "nullable")]
    cancelled_at_utc: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CheckpointRow {
    projection_name: String,
    position: i64,
    #[serde(deserialize_with = "nullable")]
    last_success_utc: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Then {
    exit_code: u8,
    report: Box<RawValue>,
}

/// A member that must be present and may be null. serde lets an `Option` member be left out
/// unless it names its own reader, which this one is.
fn nullable<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<String>, D::Error> {
    Option::deserialize(deserializer)
}
