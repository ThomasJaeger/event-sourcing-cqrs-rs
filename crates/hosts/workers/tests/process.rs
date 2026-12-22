//! The `workers` binary as an operator runs it: the exit code that says why it stopped, and a
//! clean stop when SIGINT or SIGTERM asks for one. The refusals need nothing; the rest need
//! Docker.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]
#![cfg(unix)]

use std::ffi::OsStr;
use std::net::TcpListener;
use std::os::unix::ffi::OsStrExt;
use std::time::Duration;

use postgres_testing::TestDatabase;
use process_testing::Running;
use workers::{
    ALERT_AFTER_SECONDS, BOOTSTRAP_ADMINISTRATOR, EVENT_STORE_CONNECTION_STRING,
    EVENT_STORE_DYNAMODB_SERVICE_URL, EVENT_STORE_DYNAMODB_TABLE_NAME, EVENT_STORE_PROVIDER,
    READ_MODEL_CONNECTION_STRING,
};

/// The binary under test.
const WORKERS: &str = env!("CARGO_BIN_EXE_workers");

/// sysexits' `EX_CONFIG`, which C#'s hosts exit with on a refused setting.
const EX_CONFIG: i32 = 78;

/// The line a worker logs once both lanes run.
const READY: &str = "delivering stored events and running the delay queue";

#[test]
fn a_refused_setting_exits_with_ex_config_and_says_which() {
    // Nothing listens on port 1, so a refusal that failed to happen cannot reach a database.
    let url = OsStr::new("postgres://esrcq:s3cret@localhost:1/esrcq");
    let cases: [(&[(&str, &OsStr)], &str); 12] = [
        (&[], "EVENT_STORE_CONNECTION_STRING is not set."),
        (
            &[(EVENT_STORE_CONNECTION_STRING, url)],
            "READ_MODEL_CONNECTION_STRING is not set.",
        ),
        (
            &[
                (EVENT_STORE_CONNECTION_STRING, url),
                (
                    READ_MODEL_CONNECTION_STRING,
                    OsStr::from_bytes(b"postgres://esrcq:s3cret@localhost:1/\xff"),
                ),
            ],
            "READ_MODEL_CONNECTION_STRING is not Unicode.",
        ),
        (
            &[
                (EVENT_STORE_PROVIDER, OsStr::new("DynamoDb")),
                (EVENT_STORE_CONNECTION_STRING, url),
                (READ_MODEL_CONNECTION_STRING, url),
            ],
            "EVENT_STORE_DYNAMODB_SERVICE_URL is not set.",
        ),
        (
            &[
                (EVENT_STORE_PROVIDER, OsStr::new("DynamoDb")),
                (EVENT_STORE_DYNAMODB_SERVICE_URL, url),
                (READ_MODEL_CONNECTION_STRING, url),
            ],
            "EVENT_STORE_DYNAMODB_SERVICE_URL is refused",
        ),
        (
            &[
                (
                    EVENT_STORE_DYNAMODB_TABLE_NAME,
                    OsStr::from_bytes(b"events\xff"),
                ),
                (EVENT_STORE_CONNECTION_STRING, url),
                (READ_MODEL_CONNECTION_STRING, url),
            ],
            "EVENT_STORE_DYNAMODB_TABLE_NAME is not Unicode.",
        ),
        (
            &[
                (EVENT_STORE_PROVIDER, OsStr::new("Kurrent")),
                (EVENT_STORE_CONNECTION_STRING, url),
                (READ_MODEL_CONNECTION_STRING, url),
            ],
            "EVENT_STORE_CONNECTION_STRING does not read as a KurrentDB connection string",
        ),
        (
            &[
                (EVENT_STORE_PROVIDER, OsStr::new("SqlServer")),
                (EVENT_STORE_CONNECTION_STRING, url),
                (READ_MODEL_CONNECTION_STRING, url),
            ],
            "EVENT_STORE_CONNECTION_STRING does not read as a SQL Server connection string",
        ),
        (
            &[
                (EVENT_STORE_CONNECTION_STRING, url),
                (READ_MODEL_CONNECTION_STRING, url),
                (BOOTSTRAP_ADMINISTRATOR, OsStr::new("first-admin")),
            ],
            "BootstrapAdministrator__AdministratorUserId 'first-admin' is not a Guid",
        ),
        (
            &[
                (EVENT_STORE_CONNECTION_STRING, url),
                (READ_MODEL_CONNECTION_STRING, url),
                (ALERT_AFTER_SECONDS, OsStr::new("5m")),
            ],
            "WorkerHealth__AlertAfterSeconds '5m' is not a whole number of seconds",
        ),
        (
            &[
                (EVENT_STORE_CONNECTION_STRING, url),
                (READ_MODEL_CONNECTION_STRING, url),
                ("RUST_LOG", OsStr::new("workers=loudly")),
            ],
            "RUST_LOG is refused",
        ),
        (
            &[
                (EVENT_STORE_CONNECTION_STRING, url),
                (READ_MODEL_CONNECTION_STRING, url),
                ("RUST_LOG", OsStr::from_bytes(b"workers=\xff")),
            ],
            "RUST_LOG is refused",
        ),
    ];

    for (settings, said) in cases {
        let mut worker = Running::start(WORKERS, settings);
        let status = worker.exit_status();
        let output = worker.output();

        assert_eq!(status.code(), Some(EX_CONFIG), "{output}");
        assert!(output.contains(said), "{output}");
        assert!(!output.contains("s3cret"), "{output}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn sigint_or_sigterm_stops_a_running_worker_cleanly() {
    on_postgres(|url| {
        for signal in ["INT", "TERM"] {
            let mut worker = Running::start(WORKERS, &database(&url));
            worker.wait_for(READY);

            worker.signal(signal);
            let status = worker.exit_status();
            let output = worker.output();

            assert_eq!(status.code(), Some(0), "SIG{signal}: {output}");
            assert!(output.contains("asked to stop"), "SIG{signal}: {output}");
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_worker_relays_only_once_its_administrator_can_act() {
    on_postgres(|url| {
        let administrator = "0a9f7c2e-4d6b-4c1a-9f3e-2b8d5e7a1c40";
        let mut settings = database(&url).to_vec();
        settings.push((BOOTSTRAP_ADMINISTRATOR, OsStr::new(administrator)));

        let mut worker = Running::start(WORKERS, &settings);
        worker.wait_for(READY);
        // The API authorizes from this read model, so the grant is in it before the worker
        // says it relays: the catch-up carried it, not the relay that starts after.
        let roles = current_roles(&url, administrator);
        worker.signal("TERM");
        let status = worker.exit_status();
        let output = worker.output();

        assert_eq!(roles, ["Admin"], "{output}");
        assert_eq!(status.code(), Some(0), "{output}");
        assert!(
            output.contains("the bootstrap administrator is granted the Admin role"),
            "{output}"
        );
    })
    .await;
}

#[test]
fn sigint_or_sigterm_stops_a_worker_still_waiting_for_its_database() {
    // A listener that never accepts: the kernel completes the connection, and the database's
    // greeting never comes, so the worker waits in its first connection.
    let silent = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = silent.local_addr().unwrap().port();
    let url = format!("postgres://esrcq:esrcq@127.0.0.1:{port}/esrcq");

    for signal in ["INT", "TERM"] {
        let mut worker = Running::start(WORKERS, &database(&url));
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

#[tokio::test(flavor = "multi_thread")]
async fn a_worker_whose_database_refuses_it_exits_with_one() {
    on_postgres(|url| {
        let (server, _) = url.rsplit_once('/').unwrap();
        let missing = format!("{server}/missing");

        let mut worker = Running::start(WORKERS, &database(&missing));
        let status = worker.exit_status();
        let output = worker.output();

        assert_eq!(status.code(), Some(1), "{output}");
        assert!(
            output.contains("could not connect to PostgreSQL"),
            "{output}"
        );
        assert!(output.contains("\"missing\" does not exist"), "{output}");
    })
    .await;
}

// ---------------------------------------------------------------------------------------------
// Support
// ---------------------------------------------------------------------------------------------

/// Runs a blocking check against a migrated PostgreSQL of its own, given its URL, and removes
/// the container whether or not the check passed.
async fn on_postgres(check: impl FnOnce(String) + Send + 'static) {
    let database = TestDatabase::start()
        .await
        .expect("PostgreSQL should start");
    let url = database.url().to_owned();
    let outcome = tokio::task::spawn_blocking(move || check(url)).await;
    database.stop().await.expect("PostgreSQL should stop");
    if let Err(failure) = outcome {
        if failure.is_panic() {
            std::panic::resume_unwind(failure.into_panic());
        }
        panic!("{failure}");
    }
}

/// The roles the current-roles read model holds for `user`, read from a blocking check.
fn current_roles(url: &str, user: &str) -> Vec<String> {
    tokio::runtime::Handle::current().block_on(async {
        let pool = sqlx::PgPool::connect(url).await.unwrap();
        let roles = sqlx::query_scalar(
            "SELECT role FROM read_models.current_user_roles WHERE user_id = $1::uuid",
        )
        .bind(user)
        .fetch_all(&pool)
        .await
        .unwrap();
        pool.close().await;
        roles
    })
}

/// Both connection strings naming one database, as the C# README configures them.
fn database(url: &str) -> [(&'static str, &OsStr); 2] {
    [
        (EVENT_STORE_CONNECTION_STRING, OsStr::new(url)),
        (READ_MODEL_CONNECTION_STRING, OsStr::new(url)),
    ]
}
