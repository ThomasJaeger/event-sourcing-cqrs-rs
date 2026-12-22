//! The `workers` binary on DynamoDB as an operator runs it: it brings an empty deployment up,
//! stops cleanly, reports what its lanes have left and when it cannot tell, and says which of its
//! two databases failed it. Needs Docker, but for a service that is not there.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]
#![cfg(unix)]

use std::ffi::OsStr;
use std::net::TcpListener;
use std::process::{Command, Output};
use std::time::Duration;

use dynamodb_testing::{ACCESS_KEY, CREDENTIAL, SECRET_KEY, TestDatabases};
use event_store_dynamodb::{
    DISPATCH_CHECKPOINT, DynamoDbConnection, DynamoDbEventStore, DynamoDbSettings,
};
use kernel::{
    Clock, EventMetadata, EventStore, NewEvent, StreamId, StreamPrefix, SystemClock, TenantId,
};
use postgres_testing::TestDatabase;
use process_testing::Running;
use serde_json::Value;
use uuid::Uuid;
use workers::{
    EVENT_STORE_DYNAMODB_SERVICE_URL, EVENT_STORE_DYNAMODB_TABLE_NAME, EVENT_STORE_PROVIDER,
    READ_MODEL_CONNECTION_STRING,
};

/// The binary under test.
const WORKERS: &str = env!("CARGO_BIN_EXE_workers");

/// The line a worker logs once both lanes run.
const READY: &str = "delivering stored events and running the delay queue";

/// The table these tests name, so that a host that read its default instead would be found out.
const TABLE: &str = "process-tests";

/// Nothing listens on port 1.
const NO_POSTGRES: &str = "postgres://esrcq:s3cret@localhost:1/esrcq";
const NO_DYNAMODB: &str = "http://localhost:1";

#[tokio::test(flavor = "multi_thread")]
async fn a_worker_brings_an_empty_deployment_up_and_reports_on_it() {
    let databases = TestDatabases::start()
        .await
        .expect("the databases should start");
    let service = databases.dynamodb().service_url().to_owned();
    let (server, _) = databases.postgres().url().rsplit_once('/').unwrap();
    let url = format!("{server}/fresh");
    sqlx::query("CREATE DATABASE fresh")
        .execute(databases.postgres().pool())
        .await
        .unwrap();

    let outcome = tokio::spawn(async move {
        // Before a worker migrates the database, a check says which table it could not read.
        let too_soon = status(&service, &url);
        assert_eq!(too_soon.status.code(), Some(1), "{too_soon:?}");
        assert!(
            text(&too_soon.stderr).contains("the checkpoints could not be read"),
            "{too_soon:?}"
        );

        for signal in ["INT", "TERM"] {
            let mut worker = Running::start(WORKERS, &on(&service, &url));
            worker.wait_for(READY);
            worker.signal(signal);
            let stopped = worker.exit_status();
            let output = worker.output();
            assert_eq!(stopped.code(), Some(0), "SIG{signal}: {output}");
        }

        let (code, report) = reported(&service, &url);
        assert_eq!(code, Some(0), "{report}");
        assert_eq!(report["status"], "Idle", "{report}");
        // C#'s line for a dispatch that never ran, which has no quarantine to count.
        assert_eq!(
            report["dispatch"].to_string(),
            "{\"attempts\":null,\"incomplete\":false,\"lastSuccessUtc\":null,\
             \"pendingPosition\":null,\"pendingSinceUtc\":null,\"quarantined\":null,\
             \"retryAtUtc\":null,\"source\":\"DynamoDB stream\"}"
        );

        // An event no worker is there to deliver.
        let store = store_at(&service).await;
        let position = store_an_event(&store).await;
        let (code, report) = reported(&service, &url);
        assert_eq!(code, Some(0), "{report}");
        assert_eq!(report["status"], "Processing", "{report}");
        assert_eq!(report["dispatch"]["pendingPosition"], position, "{report}");
        assert_ne!(
            report["dispatch"]["pendingSinceUtc"],
            Value::Null,
            "{report}"
        );

        // A worker delivers it, and its checkpoint is listed with the projections'.
        let report = delivered_by_a_worker(&service, &url);
        let consumers = report["consumers"].as_array().unwrap();
        let feed = consumers
            .iter()
            .find(|consumer| consumer["name"] == DISPATCH_CHECKPOINT)
            .unwrap();
        assert_eq!(feed["position"], position, "{report}");
        assert_eq!(
            feed["lastSuccessUtc"], report["dispatch"]["lastSuccessUtc"],
            "{report}"
        );
        assert_ne!(feed["lastSuccessUtc"], Value::Null, "{report}");

        // The next event is behind more workflow events than one check reads past.
        store_workflow_events(&store, 270).await;
        store_an_event(&store).await;
        let (code, report) = reported(&service, &url);
        assert_eq!(code, Some(3), "{report}");
        assert_eq!(report["status"], "Unknown", "{report}");
        assert_eq!(report["dispatch"]["incomplete"], true, "{report}");
        delivered_by_a_worker(&service, &url);

        // Each database is named when it is the one that fails.
        let no_postgres = status(&service, NO_POSTGRES);
        assert_eq!(no_postgres.status.code(), Some(1), "{no_postgres:?}");
        assert!(
            text(&no_postgres.stderr).contains("could not connect to PostgreSQL"),
            "{no_postgres:?}"
        );
        let no_dynamodb = status(NO_DYNAMODB, &url);
        assert_eq!(no_dynamodb.status.code(), Some(1), "{no_dynamodb:?}");
        assert!(
            text(&no_dynamodb.stderr).contains("the DynamoDB log could not be read"),
            "{no_dynamodb:?}"
        );
    })
    .await;
    databases.stop().await.expect("the databases should stop");
    if let Err(failure) = outcome {
        std::panic::resume_unwind(failure.into_panic());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_worker_whose_dynamodb_is_not_there_exits_with_one() {
    let mut worker = Running::start(WORKERS, &on(NO_DYNAMODB, NO_POSTGRES));
    let status = worker.exit_status();
    let output = worker.output();

    assert_eq!(status.code(), Some(1), "{output}");
    // The table comes first, so PostgreSQL's absence is not what it met.
    assert!(
        output.contains("the DynamoDB table could not be made ready"),
        "{output}"
    );
    assert!(!output.contains("s3cret"), "{output}");
}

#[tokio::test(flavor = "multi_thread")]
async fn sigint_or_sigterm_stops_a_worker_still_waiting_for_dynamodb() {
    // A listener that never accepts: the kernel completes the connection, and the service's
    // answer never comes.
    let silent = TcpListener::bind("127.0.0.1:0").unwrap();
    let service = format!("http://{}", silent.local_addr().unwrap());
    for signal in ["INT", "TERM"] {
        let mut worker = Running::start(WORKERS, &on(&service, NO_POSTGRES));
        worker.wait_for("starting");
        std::thread::sleep(Duration::from_millis(500));
        worker.signal(signal);
        let status = worker.exit_status();
        let output = worker.output();
        assert_eq!(status.code(), Some(0), "SIG{signal}: {output}");
        assert!(output.contains("asked to stop"), "SIG{signal}: {output}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_worker_goes_on_after_its_dynamodb_was_away() {
    let databases = TestDatabases::start()
        .await
        .expect("the databases should start");
    let service = databases.dynamodb().service_url().to_owned();
    let url = databases.postgres().url().to_owned();

    let mut worker = Running::start(WORKERS, &on(&service, &url));
    worker.wait_for(READY);
    let store = store_at(&service).await;
    let before = store_an_event(&store).await;
    let delivered_before = delivers(databases.postgres(), before).await;
    databases.dynamodb().freeze().await.unwrap();
    tokio::time::sleep(Duration::from_secs(3)).await;
    databases.dynamodb().thaw().await.unwrap();
    let after = store_an_event(&store).await;
    let delivered_after = delivers(databases.postgres(), after).await;
    worker.signal("TERM");
    let status = worker.exit_status();
    let output = worker.output();
    databases.stop().await.expect("the databases should stop");

    assert!(delivered_before && delivered_after, "{output}");
    assert_eq!(status.code(), Some(0), "{output}");
}

// ---------------------------------------------------------------------------------------------
// Support
// ---------------------------------------------------------------------------------------------

/// The settings of a deployment on DynamoDB, as the C# README configures them, and the
/// credentials every AWS tool reads from there.
fn on<'a>(service_url: &'a str, url: &'a str) -> [(&'static str, &'a OsStr); 6] {
    [
        (EVENT_STORE_PROVIDER, OsStr::new("DynamoDb")),
        (EVENT_STORE_DYNAMODB_SERVICE_URL, OsStr::new(service_url)),
        (EVENT_STORE_DYNAMODB_TABLE_NAME, OsStr::new(TABLE)),
        (READ_MODEL_CONNECTION_STRING, OsStr::new(url)),
        (ACCESS_KEY, OsStr::new(CREDENTIAL)),
        (SECRET_KEY, OsStr::new(CREDENTIAL)),
    ]
}

/// Runs `workers --status` to its end.
fn status(service_url: &str, url: &str) -> Output {
    Command::new(WORKERS)
        .arg("--status")
        .env_clear()
        .envs(on(service_url, url))
        .output()
        .unwrap()
}

/// The exit code and the report of a check that gave one.
fn reported(service_url: &str, url: &str) -> (Option<i32>, Value) {
    let output = status(service_url, url);
    let report = serde_json::from_slice(&output.stdout).unwrap_or_else(|_| panic!("{output:?}"));
    (output.status.code(), report)
}

/// Runs a worker until a check finds nothing left to do, and answers that check's report.
fn delivered_by_a_worker(service_url: &str, url: &str) -> Value {
    let mut worker = Running::start(WORKERS, &on(service_url, url));
    worker.wait_for(READY);
    let report = loop {
        let (_, report) = reported(service_url, url);
        if report["status"] == "Idle" {
            break report;
        }
        std::thread::sleep(Duration::from_millis(100));
    };
    worker.signal("TERM");
    assert_eq!(worker.exit_status().code(), Some(0), "{}", worker.output());
    report
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8(bytes.to_vec()).unwrap()
}

/// Whether the worker's checkpoint reaches `position` within twenty seconds.
async fn delivers(database: &TestDatabase, position: i64) -> bool {
    for _ in 0..200 {
        let reached: Option<i64> = sqlx::query_scalar(
            "SELECT position FROM read_models.projection_checkpoints WHERE projection_name = $1",
        )
        .bind(DISPATCH_CHECKPOINT)
        .fetch_optional(database.pool())
        .await
        .unwrap();
        if reached >= Some(position) {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    false
}

async fn store_at(service_url: &str) -> DynamoDbEventStore {
    let settings = DynamoDbSettings::new(service_url, Some(TABLE)).unwrap();
    DynamoDbEventStore::new(DynamoDbConnection::with_key(settings, CREDENTIAL, CREDENTIAL).await)
}

/// Stores one event no read model or workflow reads, and answers its position.
async fn store_an_event(store: &DynamoDbEventStore) -> i64 {
    let stream = StreamId::new(
        StreamPrefix::aggregate("note"),
        TenantId::DEFAULT,
        Uuid::new_v4(),
    );
    store.append(&stream, 0, &[note(&stream, 1)]).await.unwrap();
    store.read_stream(&stream, 0).await.unwrap()[0].global_position
}

/// Stores `count` events of a workflow's, which no dispatch delivers.
async fn store_workflow_events(store: &DynamoDbEventStore, count: u32) {
    let stream = StreamId::new(
        StreamPrefix::process_manager("pm-note"),
        TenantId::DEFAULT,
        Uuid::new_v4(),
    );
    let mut stored = 0;
    while stored < count {
        let next = count.min(stored + 30);
        let batch: Vec<_> = (stored + 1..=next)
            .map(|version| note(&stream, version))
            .collect();
        store
            .append_process_manager_events(&stream, stored, &batch)
            .await
            .unwrap();
        stored = next;
    }
}

fn note(stream: &StreamId, version: u32) -> NewEvent {
    let event_id = Uuid::new_v4();
    let at = SystemClock.now();
    NewEvent {
        stream_id: stream.clone(),
        stream_version: version,
        event_id,
        event_type: "NoteTaken".to_owned(),
        event_version: 1,
        payload: "{}".to_owned(),
        metadata: EventMetadata {
            event_id,
            correlation_id: Uuid::new_v4(),
            causation_id: Uuid::new_v4(),
            actor_id: Uuid::new_v4(),
            source: "Test".to_owned(),
            occurred_utc: at,
            tenant: TenantId::DEFAULT,
            idempotency_key: None,
            command_fingerprint: None,
        },
        occurred_utc: at,
    }
}
