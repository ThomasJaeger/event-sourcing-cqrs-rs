//! The `workers` binary on KurrentDB as an operator runs it: it brings an empty deployment up,
//! stops cleanly, reports what its lanes have left, and says which of its two databases failed
//! it. Needs Docker, but for a node that is not there.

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

use event_store_kurrent::{
    DISPATCH_CHECKPOINT, KurrentConnection, KurrentEventStore, KurrentSettings,
};
use kernel::{
    Clock, EventMetadata, EventStore, NewEvent, StreamId, StreamPrefix, SystemClock, TenantId,
};
use kurrent_testing::{KurrentNode, TestDatabases};
use postgres_testing::TestDatabase;
use process_testing::Running;
use serde_json::Value;
use uuid::Uuid;
use workers::{EVENT_STORE_CONNECTION_STRING, EVENT_STORE_PROVIDER, READ_MODEL_CONNECTION_STRING};

/// The binary under test.
const WORKERS: &str = env!("CARGO_BIN_EXE_workers");

/// The line a worker logs once both lanes run.
const READY: &str = "delivering stored events and running the delay queue";

/// Nothing listens on port 1.
const NO_POSTGRES: &str = "postgres://esrcq:s3cret@localhost:1/esrcq";
const NO_KURRENT: &str = "esdb://esrcq:s3cret@localhost:1?tls=false&maxDiscoverAttempts=2";

#[tokio::test(flavor = "multi_thread")]
async fn a_worker_brings_an_empty_deployment_up_and_reports_on_it() {
    let databases = TestDatabases::start()
        .await
        .expect("the databases should start");
    let node = databases.kurrent().connection_string().to_owned();
    let (server, _) = databases.postgres().url().rsplit_once('/').unwrap();
    let url = format!("{server}/fresh");
    sqlx::query("CREATE DATABASE fresh")
        .execute(databases.postgres().pool())
        .await
        .unwrap();

    let outcome = tokio::spawn(async move {
        // Before a worker migrates the database, a check says which table it could not read.
        let too_soon = status(&node, &url);
        assert_eq!(too_soon.status.code(), Some(1), "{too_soon:?}");
        assert!(
            text(&too_soon.stderr).contains("the checkpoints could not be read"),
            "{too_soon:?}"
        );

        for signal in ["INT", "TERM"] {
            let mut worker = Running::start(WORKERS, &on(&node, &url));
            worker.wait_for(READY);
            worker.signal(signal);
            let stopped = worker.exit_status();
            let output = worker.output();
            assert_eq!(stopped.code(), Some(0), "SIG{signal}: {output}");
        }

        let (code, report) = reported(&node, &url);
        assert_eq!(code, Some(0), "{report}");
        assert_eq!(report["status"], "Idle", "{report}");
        // C#'s line for a subscription that never ran, which has no quarantine to count.
        assert_eq!(
            report["dispatch"].to_string(),
            "{\"attempts\":null,\"incomplete\":false,\"lastSuccessUtc\":null,\
             \"pendingPosition\":null,\"pendingSinceUtc\":null,\"quarantined\":null,\
             \"retryAtUtc\":null,\"source\":\"KurrentDB subscription\"}"
        );

        // An event no worker is there to deliver.
        let position = store_an_event(&node).await;
        let (code, report) = reported(&node, &url);
        assert_eq!(code, Some(0), "{report}");
        assert_eq!(report["status"], "Processing", "{report}");
        assert_eq!(report["dispatch"]["pendingPosition"], position, "{report}");
        assert_ne!(
            report["dispatch"]["pendingSinceUtc"],
            Value::Null,
            "{report}"
        );

        // A worker delivers it, and its checkpoint is listed with the projections'.
        let mut worker = Running::start(WORKERS, &on(&node, &url));
        worker.wait_for(READY);
        let report = loop {
            let (_, report) = reported(&node, &url);
            if report["status"] == "Idle" {
                break report;
            }
            std::thread::sleep(Duration::from_millis(100));
        };
        worker.signal("TERM");
        assert_eq!(worker.exit_status().code(), Some(0), "{}", worker.output());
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

        // Each database is named when it is the one that fails.
        let no_postgres = status(&node, NO_POSTGRES);
        assert_eq!(no_postgres.status.code(), Some(1), "{no_postgres:?}");
        assert!(
            text(&no_postgres.stderr).contains("could not connect to PostgreSQL"),
            "{no_postgres:?}"
        );
        let no_kurrent = status(NO_KURRENT, &url);
        assert_eq!(no_kurrent.status.code(), Some(1), "{no_kurrent:?}");
        let said = text(&no_kurrent.stderr);
        assert!(
            said.contains("the KurrentDB log could not be read"),
            "{said}"
        );
        assert!(!said.contains("s3cret"), "{said}");
    })
    .await;
    databases.stop().await.expect("the databases should stop");
    if let Err(failure) = outcome {
        std::panic::resume_unwind(failure.into_panic());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_worker_whose_kurrentdb_is_not_there_exits_with_one_and_names_no_secret() {
    let database = TestDatabase::start()
        .await
        .expect("PostgreSQL should start");
    let url = database.url().to_owned();

    let outcome = tokio::task::spawn_blocking(move || {
        let mut worker = Running::start(WORKERS, &on(NO_KURRENT, &url));
        let status = worker.exit_status();
        (status, worker.output())
    })
    .await;
    database.stop().await.expect("PostgreSQL should stop");

    let (status, output) = outcome.unwrap();
    assert_eq!(status.code(), Some(1), "{output}");
    assert!(
        output.contains("the request to KurrentDB failed"),
        "{output}"
    );
    assert!(!output.contains("s3cret"), "{output}");
}

#[tokio::test(flavor = "multi_thread")]
async fn sigint_or_sigterm_stops_a_worker_still_waiting_for_kurrentdb() {
    let database = TestDatabase::start()
        .await
        .expect("PostgreSQL should start");
    let url = database.url().to_owned();

    let outcome = tokio::task::spawn_blocking(move || {
        // A listener that never accepts: the kernel completes the connection, and the server's
        // answer never comes.
        let silent = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = silent.local_addr().unwrap().port();
        let node = format!("esdb://127.0.0.1:{port}?tls=false");
        ["INT", "TERM"].map(|signal| {
            let mut worker = Running::start(WORKERS, &on(&node, &url));
            worker.wait_for("the database is migrated");
            std::thread::sleep(Duration::from_millis(500));
            worker.signal(signal);
            (signal, worker.exit_status(), worker.output())
        })
    })
    .await;
    database.stop().await.expect("PostgreSQL should stop");

    for (signal, status, output) in outcome.unwrap() {
        assert_eq!(status.code(), Some(0), "SIG{signal}: {output}");
        assert!(output.contains("asked to stop"), "SIG{signal}: {output}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_worker_goes_on_after_its_node_restarts() {
    let (node, database) = tokio::join!(KurrentNode::start_restartable(), TestDatabase::start());
    let (node, database) = (node.unwrap(), database.unwrap());
    let (address, url) = (
        node.connection_string().to_owned(),
        database.url().to_owned(),
    );

    let mut worker = Running::start(WORKERS, &on(&address, &url));
    worker.wait_for(READY);
    let before = store_an_event(&address).await;
    let delivered_before = delivers(database.pool(), before).await;
    node.pause().await.unwrap();
    worker.wait_for("the subscription ended");
    node.resume().await.unwrap();
    let after = store_an_event(&address).await;
    let delivered_after = delivers(database.pool(), after).await;
    worker.signal("TERM");
    let status = worker.exit_status();
    let output = worker.output();
    node.stop().await.unwrap();
    database.stop().await.unwrap();

    assert!(delivered_before && delivered_after, "{output}");
    assert_eq!(status.code(), Some(0), "{output}");
}

// ---------------------------------------------------------------------------------------------
// Support
// ---------------------------------------------------------------------------------------------

/// The settings of a deployment on KurrentDB, as the C# README configures them.
fn on<'a>(connection_string: &'a str, url: &'a str) -> [(&'static str, &'a OsStr); 3] {
    [
        (EVENT_STORE_PROVIDER, OsStr::new("Kurrent")),
        (EVENT_STORE_CONNECTION_STRING, OsStr::new(connection_string)),
        (READ_MODEL_CONNECTION_STRING, OsStr::new(url)),
    ]
}

/// Runs `workers --status` to its end.
fn status(connection_string: &str, url: &str) -> Output {
    Command::new(WORKERS)
        .arg("--status")
        .env_clear()
        .envs(on(connection_string, url))
        .output()
        .unwrap()
}

/// The exit code and the report of a check that gave one.
fn reported(connection_string: &str, url: &str) -> (Option<i32>, Value) {
    let output = status(connection_string, url);
    let report = serde_json::from_slice(&output.stdout).unwrap_or_else(|_| panic!("{output:?}"));
    (output.status.code(), report)
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8(bytes.to_vec()).unwrap()
}

/// Whether the worker's checkpoint reaches `position` within twenty seconds.
async fn delivers(pool: &sqlx::PgPool, position: i64) -> bool {
    for _ in 0..200 {
        let reached: Option<i64> = sqlx::query_scalar(
            "SELECT position FROM read_models.projection_checkpoints WHERE projection_name = $1",
        )
        .bind(DISPATCH_CHECKPOINT)
        .fetch_optional(pool)
        .await
        .unwrap();
        if reached >= Some(position) {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    false
}

/// Stores one event no read model or workflow reads, trying again while the node starts, and
/// answers its position.
async fn store_an_event(connection_string: &str) -> i64 {
    let settings = KurrentSettings::parse(connection_string).unwrap();
    let store = KurrentEventStore::new(KurrentConnection::new(settings).unwrap());
    let stream = StreamId::new(
        StreamPrefix::aggregate("note"),
        TenantId::DEFAULT,
        Uuid::new_v4(),
    );
    let event_id = Uuid::new_v4();
    let at = SystemClock.now();
    let event = NewEvent {
        stream_id: stream.clone(),
        stream_version: 1,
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
    };
    let mut attempts = 0;
    while let Err(error) = store.append(&stream, 0, std::slice::from_ref(&event)).await {
        attempts += 1;
        assert!(attempts < 60, "the event was never stored: {error:?}");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    store.read_stream(&stream, 0).await.unwrap()[0].global_position
}
