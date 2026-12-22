//! The `workers` binary on SQL Server as an operator runs it: it brings two empty databases up,
//! stops cleanly, reports what its lanes have left, and says which of its two databases refused
//! it. The refusals need nothing; the rest need Docker.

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

use event_store_sqlserver::{SqlServerPool, SqlServerSettings};
use process_testing::Running;
use serde_json::Value;
use sqlserver_testing::TestDatabases;
use workers::{EVENT_STORE_CONNECTION_STRING, EVENT_STORE_PROVIDER, READ_MODEL_CONNECTION_STRING};

/// The binary under test.
const WORKERS: &str = env!("CARGO_BIN_EXE_workers");

/// The line a worker logs once both lanes run.
const READY: &str = "delivering stored events and running the delay queue";

/// Nothing listens on port 1.
const NO_POSTGRES: &str = "postgres://esrcq:s3cret@localhost:1/esrcq";
const NO_SQL_SERVER: &str =
    "Server=localhost,1;Database=events;User Id=esrcq;Password=s3cret;TrustServerCertificate=True";

#[tokio::test(flavor = "multi_thread")]
async fn a_worker_brings_two_empty_databases_up_and_reports_on_them() {
    let databases = TestDatabases::start()
        .await
        .expect("the databases should start");
    let connection_string = databases
        .connection_string()
        .replace("Database=events", "Database=fresh");
    let (server, _) = databases.postgres().url().rsplit_once('/').unwrap();
    let url = format!("{server}/fresh");
    run(databases.sqlserver(), "CREATE DATABASE [fresh]").await;
    sqlx::query("CREATE DATABASE fresh")
        .execute(databases.postgres().pool())
        .await
        .unwrap();
    let fresh = SqlServerPool::new(SqlServerSettings::parse(&connection_string).unwrap(), 1);

    let outcome = tokio::spawn(async move {
        // Before anyone migrates, a check says which table it could not read.
        let too_soon = status(&connection_string, &url);
        assert_eq!(too_soon.status.code(), Some(1), "{too_soon:?}");
        assert!(
            text(&too_soon.stderr).contains("the checkpoints could not be read"),
            "{too_soon:?}"
        );

        for signal in ["INT", "TERM"] {
            let mut worker = Running::start(WORKERS, &on(&connection_string, &url));
            worker.wait_for(READY);
            worker.signal(signal);
            let stopped = worker.exit_status();
            let output = worker.output();
            assert_eq!(stopped.code(), Some(0), "SIG{signal}: {output}");
            assert!(!output.contains("yourStrong"), "{output}");
        }

        let idle = status(&connection_string, &url);
        assert_eq!(idle.status.code(), Some(0), "{idle:?}");
        let report: Value = serde_json::from_slice(&idle.stdout).unwrap();
        assert_eq!(report["status"], "Idle", "{report}");
        assert_eq!(
            report["dispatch"]["source"], "SQL Server outbox",
            "{report}"
        );

        run(
            &fresh,
            "INSERT INTO event_store.outbox_quarantine \
                 (outbox_id, event_id, event_type, event_version, payload, metadata, \
                  occurred_utc, attempt_count, final_error) \
             VALUES (1, NEWID(), 'OrderPlaced', 1, '{}', '{}', SYSDATETIMEOFFSET(), 10, 'refused')",
        )
        .await;
        fresh.close().await;
        let attention = status(&connection_string, &url);
        assert_eq!(attention.status.code(), Some(2), "{attention:?}");
        let report: Value = serde_json::from_slice(&attention.stdout).unwrap();
        assert_eq!(report["dispatch"]["quarantined"], 1, "{report}");

        // Each database is named when it is the one that fails.
        let no_postgres = status(&connection_string, NO_POSTGRES);
        assert_eq!(no_postgres.status.code(), Some(1), "{no_postgres:?}");
        assert!(
            text(&no_postgres.stderr).contains("could not connect to PostgreSQL"),
            "{no_postgres:?}"
        );
        let no_sqlserver = status(NO_SQL_SERVER, &url);
        assert_eq!(no_sqlserver.status.code(), Some(1), "{no_sqlserver:?}");
        let said = text(&no_sqlserver.stderr);
        assert!(
            said.contains(
                "could not connect to SQL Server: could not reach SQL Server at localhost:1"
            ),
            "{said}"
        );
        assert!(!said.contains("s3cret"), "{said}");
        let mut worker = Running::start(WORKERS, &on(&connection_string, NO_POSTGRES));
        // The pool tries a refused connection again until its own thirty seconds run out.
        worker.wait_for("the SQL Server database is migrated");
        worker.signal("TERM");
        assert_eq!(worker.exit_status().code(), Some(0), "{}", worker.output());
    })
    .await;
    databases.stop().await.expect("the databases should stop");
    if let Err(failure) = outcome {
        std::panic::resume_unwind(failure.into_panic());
    }
}

#[test]
fn a_worker_whose_sql_server_is_not_there_exits_with_one_and_names_no_secret() {
    let mut worker = Running::start(WORKERS, &on(NO_SQL_SERVER, NO_POSTGRES));

    let status = worker.exit_status();
    let output = worker.output();

    assert_eq!(status.code(), Some(1), "{output}");
    assert!(
        output.contains("could not connect to SQL Server"),
        "{output}"
    );
    assert!(!output.contains("s3cret"), "{output}");
}

#[test]
fn sigint_or_sigterm_stops_a_worker_still_waiting_for_sql_server() {
    // A listener that never accepts: the kernel completes the connection, and the server's
    // answer never comes, so the worker waits in its first sign-in.
    let silent = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = silent.local_addr().unwrap().port();
    let connection_string =
        format!("Server=127.0.0.1,{port};Database=events;User Id=esrcq;Password=esrcq");

    for signal in ["INT", "TERM"] {
        let mut worker = Running::start(WORKERS, &on(&connection_string, NO_POSTGRES));
        worker.wait_for("starting");
        std::thread::sleep(Duration::from_millis(500));

        worker.signal(signal);
        let status = worker.exit_status();
        let output = worker.output();

        assert_eq!(status.code(), Some(0), "SIG{signal}: {output}");
        assert!(output.contains("asked to stop"), "SIG{signal}: {output}");
    }
    drop(silent);
}

// ---------------------------------------------------------------------------------------------
// Support
// ---------------------------------------------------------------------------------------------

/// The settings of a deployment on SQL Server, as the C# README configures them.
fn on<'a>(connection_string: &'a str, url: &'a str) -> [(&'static str, &'a OsStr); 3] {
    [
        (EVENT_STORE_PROVIDER, OsStr::new("SqlServer")),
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

fn text(bytes: &[u8]) -> String {
    String::from_utf8(bytes.to_vec()).unwrap()
}

async fn run(pool: &SqlServerPool, sql: &'static str) {
    let mut session = pool.acquire().await.unwrap();
    session
        .client()
        .simple_query(sql)
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();
    session.release();
}
