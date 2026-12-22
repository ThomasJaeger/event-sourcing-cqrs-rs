//! `workers --status` as a monitor runs it: one line of JSON on standard output, every reason on
//! standard error, and the exit code C#'s `Workers --status` gives. The refusals need nothing;
//! the rest need Docker.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]
#![cfg(unix)]

use std::ffi::OsStr;
use std::net::TcpListener;
use std::process::{Child, Command, Stdio};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use postgres_testing::TestDatabase;
use serde_json::Value;
use workers::{ALERT_AFTER_SECONDS, EVENT_STORE_CONNECTION_STRING, READ_MODEL_CONNECTION_STRING};

/// The binary under test.
const WORKERS: &str = env!("CARGO_BIN_EXE_workers");

/// Longer than the check's own thirty seconds, so a check that hangs fails here, not in CI's
/// timeout.
const PATIENCE: Duration = Duration::from_secs(45);

/// The sentence every failed check ends with, after its reason.
const ADVICE: &str = "). Check configuration, migrations and connectivity.\n";

#[test]
fn a_check_refuses_a_setting_first_and_another_argument_next() {
    // Nothing listens on port 1, so a refusal that failed to happen cannot reach a database.
    let url = "postgres://esrcq:s3cret@localhost:1/esrcq";

    // C# reads its settings before it looks at the arguments.
    let unset = Check::start(&[], &["--status", "--verbose"]).finish();
    assert_eq!(unset.code, Some(78), "{unset:?}");
    assert_eq!(unset.stderr, "EVENT_STORE_CONNECTION_STRING is not set.\n");
    assert_eq!(unset.stdout, "");

    let mut settings = database(url).to_vec();
    settings.push((ALERT_AFTER_SECONDS, OsStr::new("0")));
    let threshold = Check::start(&settings, &["--status"]).finish();
    assert_eq!(threshold.code, Some(78), "{threshold:?}");
    assert_eq!(
        threshold.stderr,
        "WorkerHealth__AlertAfterSeconds '0' is not a whole number of seconds from 1 to \
         2147483647, written in digits alone.\n"
    );
    assert_eq!(threshold.stdout, "");

    for arguments in [
        &["--status", "--verbose"][..],
        &["--verbose", "--status"],
        &["--status", "--status"],
    ] {
        let usage = Check::start(&database(url), arguments).finish();
        assert_eq!(usage.code, Some(64), "{arguments:?}: {usage:?}");
        assert_eq!(usage.stderr, "Usage: workers --status\n", "{arguments:?}");
        assert_eq!(usage.stdout, "", "{arguments:?}");
    }
}

#[test]
fn only_the_exact_flag_asks_for_a_check() {
    // C# compares the flag exactly, so `--STATUS` runs the worker, which logs its refusal on
    // standard output where a check says it on standard error.
    let worker = Check::start(&[], &["--STATUS"]).finish();

    assert_eq!(worker.code, Some(78), "{worker:?}");
    assert!(
        worker.stdout.contains("the configuration is refused"),
        "{worker:?}"
    );
    assert_eq!(worker.stderr, "");
}

#[test]
fn a_check_whose_database_refuses_the_connection_exits_with_one_at_once_and_names_no_secret() {
    let url = "postgres://esrcq:s3cret@localhost:1/esrcq";

    let started = Instant::now();
    let failed = Check::start(&database(url), &["--status"]).finish();

    // C# reports a refused connection at once. A pool would try it again for thirty seconds.
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(failed.code, Some(1), "{failed:?}");
    assert!(
        failed
            .stderr
            .starts_with("Worker status unavailable (could not connect to PostgreSQL: "),
        "{failed:?}"
    );
    assert!(failed.stderr.ends_with(ADVICE), "{failed:?}");
    assert!(!failed.stderr.contains("s3cret"), "{failed:?}");
    assert_eq!(failed.stdout, "");
}

#[test]
fn sigint_or_sigterm_cuts_a_check_short_with_exit_code_one() {
    // A listener that never accepts: the kernel completes the connection, and the database's
    // greeting never comes, so the check waits in its first read.
    let silent = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = silent.local_addr().unwrap().port();
    let url = format!("postgres://esrcq:esrcq@127.0.0.1:{port}/esrcq");

    for signal in ["INT", "TERM"] {
        let check = Check::start(&database(&url), &["--status"]);
        std::thread::sleep(Duration::from_secs(1));
        check.signal(signal);
        let interrupted = check.finish();

        assert_eq!(interrupted.code, Some(1), "SIG{signal}: {interrupted:?}");
        assert_eq!(
            interrupted.stderr,
            format!("Worker status unavailable (the check was interrupted{ADVICE}"),
            "SIG{signal}"
        );
        assert_eq!(interrupted.stdout, "", "SIG{signal}");
    }
    drop(silent);
}

// The binary's own bytes, as a monitor reads them: every member in C#'s order and form. Only the
// observation is the run's to choose, so it is checked for C#'s form and then set aside.
#[tokio::test(flavor = "multi_thread")]
async fn a_check_prints_one_line_of_json_and_exits_with_what_it_found() {
    on_postgres(|url| {
        let idle = Check::start(&database(&url), &["--status"]).finish();
        assert_eq!(idle.code, Some(0), "{idle:?}");
        assert_eq!(idle.stderr, "");
        assert_eq!(
            without_observation(&idle.stdout),
            "{\"observedUtc\":(observed),\"alertAfter\":\"00:01:00\",\
             \"dispatch\":{\"source\":\"PostgreSQL outbox\",\"pendingPosition\":null,\
             \"pendingSinceUtc\":null,\"lastSuccessUtc\":null,\"quarantined\":0,\"attempts\":null,\
             \"retryAtUtc\":null,\"incomplete\":false},\
             \"scheduled\":{\"overdue\":0,\"oldestDueUtc\":null,\"quarantined\":0},\
             \"consumers\":[],\"oldestDispatchAge\":null,\"oldestOverdueAge\":null,\
             \"needsAttention\":false,\"status\":\"Idle\"}"
        );

        execute(&url, &[QUARANTINE_ONE_OUTBOX_ROW]);
        let quarantined = Check::start(&database(&url), &["--status"]).finish();
        assert_eq!(quarantined.code, Some(2), "{quarantined:?}");
        assert_eq!(quarantined.stderr, "");
        assert_eq!(
            without_observation(&quarantined.stdout),
            "{\"observedUtc\":(observed),\"alertAfter\":\"00:01:00\",\
             \"dispatch\":{\"source\":\"PostgreSQL outbox\",\"pendingPosition\":null,\
             \"pendingSinceUtc\":null,\"lastSuccessUtc\":null,\"quarantined\":1,\"attempts\":null,\
             \"retryAtUtc\":null,\"incomplete\":false},\
             \"scheduled\":{\"overdue\":0,\"oldestDueUtc\":null,\"quarantined\":0},\
             \"consumers\":[],\"oldestDispatchAge\":null,\"oldestOverdueAge\":null,\
             \"needsAttention\":true,\"status\":\"Attention\"}"
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_report_that_cannot_be_written_exits_with_one_and_says_why() {
    on_postgres(|url| {
        // A pipe no one reads: its reading end is closed before the check starts, so the one
        // write of an Idle report fails, which would otherwise exit 0.
        let (reader, writer) = std::io::pipe().unwrap();
        drop(reader);

        let unwritten =
            Check::start_writing_to(&database(&url), &["--status"], Stdio::from(writer)).finish();

        assert_eq!(unwritten.code, Some(1), "{unwritten:?}");
        assert_eq!(
            unwritten.stderr,
            "The worker status report could not be written (Broken pipe (os error 32)).\n"
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_threshold_a_check_alerts_at_is_the_one_the_environment_names() {
    on_postgres(|url| {
        execute(&url, &[ENQUEUE_ONE_OUTBOX_ROW]);
        std::thread::sleep(Duration::from_millis(1_100));

        let fresh = Check::start(&database(&url), &["--status"]).finish();
        assert_eq!(fresh.code, Some(0), "{fresh:?}");
        assert_eq!(one_json_line(&fresh.stdout)["status"], "Processing");

        let mut settings = database(&url).to_vec();
        settings.push((ALERT_AFTER_SECONDS, OsStr::new("1")));
        let late = Check::start(&settings, &["--status"]).finish();
        assert_eq!(late.code, Some(2), "{late:?}");
        let report = one_json_line(&late.stdout);
        assert_eq!(report["alertAfter"], "00:00:01", "{report}");
        assert_eq!(report["status"], "Attention", "{report}");
        assert_eq!(report["dispatch"]["pendingPosition"], 41, "{report}");
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_check_on_a_database_no_one_migrated_exits_with_one_and_says_what_it_could_not_read() {
    on_postgres(|url| {
        execute(&url, &["CREATE DATABASE never_migrated"]);
        let (server, _) = url.rsplit_once('/').unwrap();
        let bare = format!("{server}/never_migrated");

        let failed = Check::start(&database(&bare), &["--status"]).finish();

        assert_eq!(failed.code, Some(1), "{failed:?}");
        assert!(
            failed.stderr.starts_with(
                "Worker status unavailable (the checkpoints could not be read: \
                 error returned from database: relation \"read_models.projection_checkpoints\" \
                 does not exist"
            ),
            "{failed:?}"
        );
        assert!(failed.stderr.ends_with(ADVICE), "{failed:?}");
        assert_eq!(failed.stdout, "");
    })
    .await;
}

// ---------------------------------------------------------------------------------------------
// Support
// ---------------------------------------------------------------------------------------------

const QUARANTINE_ONE_OUTBOX_ROW: &str = "\
    INSERT INTO event_store.outbox_quarantine \
        (outbox_id, event_id, event_type, payload, metadata, occurred_utc, attempt_count, final_error) \
    VALUES (1, gen_random_uuid(), 'OrderPlaced', '{}', '{}', now(), 5, 'refused five times')";

const ENQUEUE_ONE_OUTBOX_ROW: &str = "\
    INSERT INTO event_store.outbox \
        (event_id, event_type, payload, metadata, occurred_utc, global_position) \
    VALUES (gen_random_uuid(), 'OrderPlaced', '{}', '{}', now(), 41)";

/// A `workers --status` run, its standard output and error read as they come. Dropping it kills
/// the process, so a failed test leaves nothing running.
struct Check {
    child: Child,
    stdout: Option<JoinHandle<String>>,
    stderr: Option<JoinHandle<String>>,
}

/// What a finished run said, and the code it exited with.
#[derive(Debug)]
struct Finished {
    code: Option<i32>,
    stdout: String,
    stderr: String,
}

impl Check {
    fn start(settings: &[(&str, &OsStr)], arguments: &[&str]) -> Self {
        Self::start_writing_to(settings, arguments, Stdio::piped())
    }

    /// Starts a run whose standard output goes to `stdout`, read here only when it is piped.
    fn start_writing_to(settings: &[(&str, &OsStr)], arguments: &[&str], stdout: Stdio) -> Self {
        let mut child = Command::new(WORKERS)
            .args(arguments)
            .env_clear()
            .envs(settings.iter().copied())
            .stdin(Stdio::null())
            .stdout(stdout)
            .stderr(Stdio::piped())
            .spawn()
            .expect("the binary should start");
        let stdout = child.stdout.take().map(read_all);
        let stderr = child.stderr.take().expect("standard error is piped");
        Self {
            child,
            stdout,
            stderr: Some(read_all(stderr)),
        }
    }

    /// Sends the signal `name`, such as `INT` or `TERM`.
    fn signal(&self, name: &str) {
        let sent = Command::new("kill")
            .arg(format!("-{name}"))
            .arg(self.child.id().to_string())
            .status()
            .expect("kill should run");
        assert!(sent.success(), "kill -{name} failed: {sent}");
    }

    fn finish(mut self) -> Finished {
        let deadline = Instant::now() + PATIENCE;
        let status = loop {
            if let Some(status) = self.child.try_wait().expect("the status should read") {
                break status;
            }
            assert!(
                Instant::now() < deadline,
                "the check did not exit within {PATIENCE:?}"
            );
            std::thread::sleep(Duration::from_millis(20));
        };
        let joined = |reader: JoinHandle<String>| reader.join().expect("the reader should finish");
        Finished {
            code: status.code(),
            // A run whose standard output went elsewhere left nothing to read here.
            stdout: self.stdout.take().map(joined).unwrap_or_default(),
            stderr: joined(self.stderr.take().expect("standard error is read once")),
        }
    }
}

impl Drop for Check {
    fn drop(&mut self) {
        // Already exited when the test passed; killed when it failed first.
        self.child.kill().unwrap_or_default();
        self.child.wait().map(drop).unwrap_or_default();
    }
}

fn read_all(mut stream: impl std::io::Read + Send + 'static) -> JoinHandle<String> {
    std::thread::spawn(move || {
        let mut text = String::new();
        stream
            .read_to_string(&mut text)
            .expect("the stream should be UTF-8");
        text
    })
}

/// The report, which must be standard output's one line.
fn one_json_line(stdout: &str) -> Value {
    serde_json::from_str(the_one_line(stdout)).unwrap()
}

fn the_one_line(stdout: &str) -> &str {
    stdout
        .strip_suffix('\n')
        .filter(|line| !line.contains('\n'))
        .unwrap_or_else(|| panic!("standard output is not one line: {stdout:?}"))
}

/// Standard output's one line with the observation, which leads the report, replaced by
/// `(observed)` once it is found to be an instant as .NET writes one: whole seconds, then up to
/// seven fraction digits with the trailing zeros trimmed, then `+00:00`.
fn without_observation(stdout: &str) -> String {
    let line = the_one_line(stdout);
    let (observed, rest) = line
        .strip_prefix("{\"observedUtc\":\"")
        .and_then(|rest| rest.split_once('"'))
        .unwrap_or_else(|| panic!("the report does not lead with its observation: {line}"));
    let instant = observed
        .strip_suffix("+00:00")
        .unwrap_or_else(|| panic!("the observation is not written with +00:00: {observed}"));
    let (seconds, fraction) = match instant.split_once('.') {
        Some((seconds, fraction)) => (seconds, Some(fraction)),
        None => (instant, None),
    };
    let shape = "dddd-dd-ddTdd:dd:dd";
    assert!(
        seconds.len() == shape.len()
            && seconds
                .bytes()
                .zip(shape.bytes())
                .all(|(byte, form)| match form {
                    b'd' => byte.is_ascii_digit(),
                    _ => byte == form,
                })
            && fraction.is_none_or(|fraction| {
                (1..=7).contains(&fraction.len())
                    && fraction.bytes().all(|byte| byte.is_ascii_digit())
                    && !fraction.ends_with('0')
            }),
        "the observation is not an instant as .NET writes one: {observed}"
    );
    format!("{{\"observedUtc\":(observed){rest}")
}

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

/// Runs each statement against the database at `url`, from a blocking check.
fn execute(url: &str, statements: &[&'static str]) {
    tokio::runtime::Handle::current().block_on(async {
        let pool = sqlx::PgPool::connect(url).await.unwrap();
        for &statement in statements {
            sqlx::raw_sql(statement).execute(&pool).await.unwrap();
        }
        pool.close().await;
    });
}

/// Both connection strings naming one database, as the C# README configures them.
fn database(url: &str) -> [(&'static str, &OsStr); 2] {
    [
        (EVENT_STORE_CONNECTION_STRING, OsStr::new(url)),
        (READ_MODEL_CONNECTION_STRING, OsStr::new(url)),
    ]
}
