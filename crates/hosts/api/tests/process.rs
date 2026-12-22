//! The `api` binary as an operator runs it: the exit code that says why it stopped, the address it
//! serves on, in plain text and over TLS, a clean stop when SIGINT or SIGTERM asks for one, and
//! many commands for one order sent at once. The host connects to its database when a request
//! first needs it, so only the last two tests need Docker.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]
#![cfg(unix)]

use std::ffi::OsStr;
use std::io::{Read as _, Write as _};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::os::unix::ffi::OsStrExt;
use std::path::PathBuf;
use std::process::ExitStatus;
use std::sync::Arc;
use std::time::Duration;

use api::{
    API_LISTEN_URL, API_TLS_CERTIFICATE_FILE, API_TLS_PRIVATE_KEY_FILE,
    FORWARDED_IDENTITY_SIGNING_SECRET, SigningKey,
};
use dynamodb_testing::{ACCESS_KEY, CREDENTIAL, SECRET_KEY};
use event_store_dynamodb::{DynamoDbConnection, DynamoDbEventStore, DynamoDbSettings, provision};
use event_store_kurrent::{KurrentConnection, KurrentEventStore, KurrentSettings};
use hosting::{
    EVENT_STORE_CONNECTION_STRING, EVENT_STORE_DYNAMODB_SERVICE_URL, EVENT_STORE_PROVIDER,
    READ_MODEL_CONNECTION_STRING,
};
use kernel::EventStore as _;
use postgres_testing::TestDatabase;
use process_testing::Running;
use rcgen::{CertifiedKey, KeyPair, generate_simple_self_signed};
use sqlserver_testing::TestDatabases;
use sqlx::postgres::PgPool;
use tokio::task::JoinError;
use tokio_rustls::rustls;
use tokio_rustls::rustls::pki_types::ServerName;
use uuid::Uuid;

/// The binary under test.
const API: &str = env!("CARGO_BIN_EXE_api");

/// sysexits' `EX_CONFIG`, which C#'s hosts exit with on a refused setting.
const EX_CONFIG: i32 = 78;

/// The line the host logs once it listens in plain text.
const READY: &str = "serving HTTP ";

/// The line the host logs once it listens over TLS.
const READY_OVER_TLS: &str = "serving HTTPS";

const SECRET: &str = "process-test-forwarded-identity-s3cret";

/// Nothing listens on port 1, so a host that tried to reach this database would be refused.
const NO_DATABASE: &str = "postgres://esrcq:s3cret@127.0.0.1:1/esrcq";

const ADMIN: Uuid = Uuid::from_u128(0x0a9f_7c2e_4d6b_4c1a_9f3e_2b8d_5e7a_1c40);

#[test]
fn a_refused_setting_exits_with_ex_config_and_says_which() {
    let url = OsStr::new(NO_DATABASE);
    let secret = OsStr::new(SECRET);
    let database = [
        (EVENT_STORE_CONNECTION_STRING, url),
        (READ_MODEL_CONNECTION_STRING, url),
    ];
    let with = |more: &[(&'static str, &'static OsStr)]| {
        let mut settings = database.to_vec();
        settings.extend_from_slice(more);
        settings
    };
    let cases = [
        (Vec::new(), "EVENT_STORE_CONNECTION_STRING is not set."),
        (with(&[]), "FORWARDED_IDENTITY_SIGNING_SECRET is not set."),
        (
            with(&[(
                FORWARDED_IDENTITY_SIGNING_SECRET,
                OsStr::new("short-s3cret"),
            )]),
            "FORWARDED_IDENTITY_SIGNING_SECRET must be at least 32 characters.",
        ),
        (
            with(&[(
                FORWARDED_IDENTITY_SIGNING_SECRET,
                OsStr::from_bytes(b"process-test-forwarded-identity-s3cret-\xff"),
            )]),
            "FORWARDED_IDENTITY_SIGNING_SECRET is not Unicode.",
        ),
        (
            with(&[(EVENT_STORE_PROVIDER, OsStr::new("SqlServer"))]),
            "EVENT_STORE_CONNECTION_STRING does not read as a SQL Server connection string",
        ),
        (
            with(&[(EVENT_STORE_PROVIDER, OsStr::new("Kurrent"))]),
            "EVENT_STORE_CONNECTION_STRING does not read as a KurrentDB connection string",
        ),
        (
            with(&[(FORWARDED_IDENTITY_SIGNING_SECRET, secret)]),
            "API_LISTEN_URL is not set.",
        ),
        (
            with(&[
                (FORWARDED_IDENTITY_SIGNING_SECRET, secret),
                (API_LISTEN_URL, OsStr::new("localhost:8080")),
            ]),
            "API_LISTEN_URL 'localhost:8080' is not an http or https URL of an address and a port",
        ),
        (
            with(&[
                (FORWARDED_IDENTITY_SIGNING_SECRET, secret),
                (API_LISTEN_URL, OsStr::new("https://127.0.0.1:0")),
            ]),
            "API_TLS_CERTIFICATE_FILE is not set, and API_LISTEN_URL asks for https.",
        ),
        (
            with(&[
                (FORWARDED_IDENTITY_SIGNING_SECRET, secret),
                (API_LISTEN_URL, OsStr::new("https://127.0.0.1:0")),
                (
                    API_TLS_CERTIFICATE_FILE,
                    OsStr::new("/nonexistent/api-process-test/host.crt"),
                ),
                (
                    API_TLS_PRIVATE_KEY_FILE,
                    OsStr::new("/nonexistent/api-process-test/host.key"),
                ),
            ]),
            "API_TLS_CERTIFICATE_FILE '/nonexistent/api-process-test/host.crt' could not be read.",
        ),
        (
            with(&[
                (FORWARDED_IDENTITY_SIGNING_SECRET, secret),
                (API_LISTEN_URL, OsStr::new("http://127.0.0.1:0")),
                (
                    API_TLS_PRIVATE_KEY_FILE,
                    OsStr::new("/nonexistent/api-process-test/host.key"),
                ),
            ]),
            "API_TLS_PRIVATE_KEY_FILE is set, and API_LISTEN_URL asks for plain http.",
        ),
    ];

    for (settings, said) in cases {
        let mut api = Running::start(API, &settings);
        let status = api.exit_status();
        let output = api.output();

        assert_eq!(status.code(), Some(EX_CONFIG), "{output}");
        assert!(output.contains(said), "{output}");
        assert!(!output.contains("s3cret"), "{output}");
    }
}

#[test]
fn the_host_serves_until_sigint_or_sigterm_stops_it() {
    for signal in ["INT", "TERM"] {
        let mut api = serving(NO_DATABASE, "http://127.0.0.1:0");
        let address = address_in(&api.wait_for(READY));

        let answer = exchange(
            address,
            "GET /commands HTTP/1.1\r\nHost: api\r\nConnection: close\r\n\r\n",
        );
        assert!(answer.starts_with("HTTP/1.1 200 OK\r\n"), "{answer}");
        assert!(
            answer.contains("\r\ncontent-type: application/json; charset=utf-8\r\n"),
            "{answer}"
        );
        assert!(
            answer.ends_with("\r\n\r\n[\"AddOrderLine\",\"AdjustInventory\",\"CancelOrder\",\"CreateInventory\",\"DeliverShipment\",\"DispatchShipment\",\"DraftOrder\",\"MarkOrderCompleted\",\"PlaceOrder\",\"RefundPayment\",\"RemoveOrderLine\",\"ReturnShipment\",\"SetOrderShippingAddress\",\"ShipOrder\"]"),
            "{answer}"
        );

        api.signal(signal);
        let status = api.exit_status();
        let output = api.output();

        assert_eq!(status.code(), Some(0), "SIG{signal}: {output}");
        assert!(output.contains("asked to stop"), "SIG{signal}: {output}");
        assert!(output.contains("stopped"), "SIG{signal}: {output}");
        assert!(!output.contains("s3cret"), "SIG{signal}: {output}");
    }
}

#[test]
fn the_host_serves_over_tls_with_the_certificate_it_is_given() {
    let files = IssuedFiles::new();
    let mut api = Running::start(
        API,
        &[
            (EVENT_STORE_CONNECTION_STRING, OsStr::new(NO_DATABASE)),
            (READ_MODEL_CONNECTION_STRING, OsStr::new(NO_DATABASE)),
            (FORWARDED_IDENTITY_SIGNING_SECRET, OsStr::new(SECRET)),
            (API_LISTEN_URL, OsStr::new("https://127.0.0.1:0")),
            (API_TLS_CERTIFICATE_FILE, files.certificate.as_os_str()),
            (API_TLS_PRIVATE_KEY_FILE, files.key.as_os_str()),
        ],
    );
    let address = address_in(&api.wait_for(READY_OVER_TLS));

    let answer = exchange_over_tls(
        address,
        &files.issued,
        "GET /commands HTTP/1.1\r\nHost: api\r\nConnection: close\r\n\r\n",
    );
    assert!(answer.starts_with("HTTP/1.1 200 OK\r\n"), "{answer}");
    assert!(answer.ends_with("\"ShipOrder\"]"), "{answer}");

    let plain = exchange_bytes(
        address,
        "GET /commands HTTP/1.1\r\nHost: api\r\nConnection: close\r\n\r\n",
    );
    assert!(
        !plain.starts_with(b"HTTP/"),
        "the TLS port answered plain text: {}",
        String::from_utf8_lossy(&plain)
    );

    api.signal("TERM");
    let status = api.exit_status();
    let output = api.output();
    assert_eq!(status.code(), Some(0), "{output}");
    assert!(!output.contains("PRIVATE KEY"), "{output}");
    assert!(!output.contains("s3cret"), "{output}");
}

#[test]
fn a_request_over_http_is_held_to_the_body_limit() {
    let mut api = serving(NO_DATABASE, "http://127.0.0.1:0");
    let address = address_in(&api.wait_for(READY));
    let identity = format!("{};Admin", ADMIN.simple());
    let signature = signing_key().sign(&identity);

    let declared = exchange(
        address,
        &format!(
            "POST /commands HTTP/1.1\r\nHost: api\r\nConnection: close\r\n\
             Content-Type: application/json\r\nContent-Length: 30000001\r\n\
             X-Forwarded-Identity: {identity}\r\nX-Forwarded-Identity-Signature: {signature}\r\n\r\n"
        ),
    );
    assert!(
        declared.starts_with("HTTP/1.1 413 Payload Too Large\r\n"),
        "{declared}"
    );

    let mut stream = TcpStream::connect(address).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(20)))
        .unwrap();
    stream
        .write_all(
            format!(
                "POST /commands HTTP/1.1\r\nHost: api\r\nConnection: close\r\n\
                 Content-Type: application/json\r\nTransfer-Encoding: chunked\r\n\
                 X-Forwarded-Identity: {identity}\r\nX-Forwarded-Identity-Signature: {signature}\r\n\r\n"
            )
            .as_bytes(),
        )
        .unwrap();
    let chunk = format!("100000\r\n{}\r\n", " ".repeat(0x10_0000));
    // Thirty-one chunks of a mebibyte pass the limit; the host answers and may close the
    // connection before the client finishes, so a refused write ends the sending.
    for _ in 0..31 {
        if stream.write_all(chunk.as_bytes()).is_err() {
            break;
        }
    }
    let mut streamed = String::new();
    stream.read_to_string(&mut streamed).unwrap_or_default();
    assert!(
        streamed.starts_with("HTTP/1.1 413 Payload Too Large\r\n"),
        "{streamed}"
    );

    api.signal("TERM");
    assert_eq!(api.exit_status().code(), Some(0), "{}", api.output());
}

#[test]
fn an_address_already_taken_exits_with_one() {
    let taken = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = taken.local_addr().unwrap().to_string();

    let mut api = serving(NO_DATABASE, &format!("http://{address}"));
    let status = api.exit_status();
    let output = api.output();

    assert_eq!(status.code(), Some(1), "{output}");
    assert!(
        output.contains(&format!("could not listen on {address}")),
        "{output}"
    );
    drop(taken);
}

/// More requests than either pool has connections, all for the one order whose lock each holds
/// while it appends.
const LINES: usize = 64;

#[tokio::test(flavor = "multi_thread")]
async fn commands_for_one_order_sent_at_once_are_all_carried_out() {
    let database = TestDatabase::start()
        .await
        .expect("PostgreSQL should start");
    let url = database.url().to_owned();
    let pool = database.pool().clone();
    let sent = tokio::spawn(async move {
        make_administrator(&pool).await;
        let sent = sent_at_once("Postgres", url.clone(), url).await;
        let stored: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM event_store.events WHERE event_type = 'OrderLineAdded'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        (sent, stored)
    })
    .await;
    database.stop().await.expect("PostgreSQL should stop");
    assert_all_carried_out(sent);
}

#[tokio::test(flavor = "multi_thread")]
async fn commands_for_one_order_sent_at_once_are_all_carried_out_on_sql_server() {
    let databases = TestDatabases::start()
        .await
        .expect("the databases should start");
    let url = databases.postgres().url().to_owned();
    let connection_string = databases.connection_string().to_owned();
    let postgres = databases.postgres().pool().clone();
    let sqlserver = databases.sqlserver().clone();
    let sent = tokio::spawn(async move {
        make_administrator(&postgres).await;
        let sent = sent_at_once("SqlServer", connection_string, url).await;
        let mut session = sqlserver.acquire().await.unwrap();
        let stored = session
            .client()
            .simple_query(
                "SELECT COUNT_BIG(*) FROM event_store.events WHERE event_type = 'OrderLineAdded'",
            )
            .await
            .unwrap()
            .into_row()
            .await
            .unwrap()
            .and_then(|row| row.get::<i64, _>(0))
            .unwrap();
        session.release();
        // The read models' database has an event_store schema too, and nothing writes there.
        let strays: i64 = sqlx::query_scalar("SELECT count(*) FROM event_store.events")
            .fetch_one(&postgres)
            .await
            .unwrap();
        assert_eq!(strays, 0);
        (sent, stored)
    })
    .await;
    databases.stop().await.expect("the databases should stop");
    assert_all_carried_out(sent);
}

#[tokio::test(flavor = "multi_thread")]
async fn commands_for_one_order_sent_at_once_are_all_carried_out_on_kurrentdb() {
    let databases = kurrent_testing::TestDatabases::start()
        .await
        .expect("the databases should start");
    let url = databases.postgres().url().to_owned();
    let connection_string = databases.kurrent().connection_string().to_owned();
    let postgres = databases.postgres().pool().clone();
    let sent = tokio::spawn(async move {
        make_administrator(&postgres).await;
        let settings = KurrentSettings::parse(&connection_string).unwrap();
        let store = KurrentEventStore::new(KurrentConnection::new(settings).unwrap());
        let sent = sent_at_once("Kurrent", connection_string, url).await;
        let log = store.read_all(0, 1_000).await.unwrap();
        let stored = log
            .iter()
            .filter(|event| event.event_type == "OrderLineAdded")
            .count();
        // The read models' database has an event_store schema too, and no event goes there.
        let strays: i64 = sqlx::query_scalar("SELECT count(*) FROM event_store.events")
            .fetch_one(&postgres)
            .await
            .unwrap();
        assert_eq!(strays, 0);
        (sent, i64::try_from(stored).unwrap())
    })
    .await;
    databases.stop().await.expect("the databases should stop");
    assert_all_carried_out(sent);
}

#[tokio::test(flavor = "multi_thread")]
async fn commands_for_one_order_sent_at_once_are_all_carried_out_on_dynamodb() {
    let databases = dynamodb_testing::TestDatabases::start()
        .await
        .expect("the databases should start");
    let url = databases.postgres().url().to_owned();
    let service_url = databases.dynamodb().service_url().to_owned();
    let postgres = databases.postgres().pool().clone();
    let sent = tokio::spawn(async move {
        make_administrator(&postgres).await;
        let settings = DynamoDbSettings::new(&service_url, None).unwrap();
        let connection = DynamoDbConnection::with_key(settings, CREDENTIAL, CREDENTIAL).await;
        // The Workers host makes the table; this host never does.
        provision(&connection).await.unwrap();
        let store = DynamoDbEventStore::new(connection);
        let sent = sent_at_once("DynamoDb", service_url, url).await;
        let log = store.read_all(0, 1_000).await.unwrap();
        let stored = log
            .iter()
            .filter(|event| event.event_type == "OrderLineAdded")
            .count();
        // The read models' database has an event_store schema too, and no event goes there.
        let strays: i64 = sqlx::query_scalar("SELECT count(*) FROM event_store.events")
            .fetch_one(&postgres)
            .await
            .unwrap();
        assert_eq!(strays, 0);
        (sent, i64::try_from(stored).unwrap())
    })
    .await;
    databases.stop().await.expect("the databases should stop");
    assert_all_carried_out(sent);
}

async fn make_administrator(pool: &PgPool) {
    sqlx::query("INSERT INTO read_models.current_user_roles (user_id, role) VALUES ($1, 'Admin')")
        .bind(ADMIN)
        .execute(pool)
        .await
        .unwrap();
}

/// What the host answered to [`LINES`] commands for one order, how it stopped, and its log.
struct Sent {
    answers: Vec<String>,
    status: ExitStatus,
    output: String,
}

/// Starts the host on `provider`, drafts an order and sends it [`LINES`] lines at once.
async fn sent_at_once(provider: &'static str, events: String, read_models: String) -> Sent {
    tokio::task::spawn_blocking(move || {
        let mut api = serving_on(provider, &events, &read_models, "http://127.0.0.1:0");
        let address = address_in(&api.wait_for(READY));
        let order_id = Uuid::new_v4();
        let drafted = post(
            address,
            "draft",
            &format!(
                r#"{{"type":"DraftOrder","payload":{{"orderId":"{order_id}","customerId":"{}"}}}}"#,
                Uuid::new_v4()
            ),
        );
        assert!(
            drafted.starts_with("HTTP/1.1 202 Accepted\r\n"),
            "{drafted}"
        );

        let senders: Vec<_> = (0..LINES)
            .map(|line| {
                std::thread::spawn(move || {
                    post(
                        address,
                        &format!("line-{line}"),
                        &format!(
                            r#"{{"type":"AddOrderLine","payload":{{"orderId":"{order_id}","lineId":"{}","sku":"SKU-{line}","quantity":1,"unitPrice":{{"amount":12.50,"currency":{{"code":"USD"}}}}}}}}"#,
                            Uuid::new_v4()
                        ),
                    )
                })
            })
            .collect();
        let answers = senders
            .into_iter()
            .map(|sender| sender.join().unwrap())
            .collect();
        api.signal("TERM");
        let status = api.exit_status();
        Sent {
            answers,
            status,
            output: api.output(),
        }
    })
    .await
    .unwrap()
}

fn assert_all_carried_out(outcome: Result<(Sent, i64), JoinError>) {
    let (sent, stored) = match outcome {
        Ok(outcome) => outcome,
        Err(failure) if failure.is_panic() => std::panic::resume_unwind(failure.into_panic()),
        Err(failure) => panic!("{failure}"),
    };
    let refused: Vec<&String> = sent
        .answers
        .iter()
        .filter(|answer| !answer.starts_with("HTTP/1.1 202 Accepted\r\n"))
        .collect();
    assert!(
        refused.is_empty(),
        "{} of {LINES} were not accepted, the first:\n{}\n\n{}",
        refused.len(),
        refused[0],
        sent.output
    );
    assert_eq!(stored, i64::try_from(LINES).unwrap());
    assert_eq!(sent.status.code(), Some(0), "{}", sent.output);
}

// ---------------------------------------------------------------------------------------------
// Support
// ---------------------------------------------------------------------------------------------

fn signing_key() -> SigningKey {
    SigningKey::from_secret(Some(SECRET)).unwrap()
}

/// The host started in plain text on PostgreSQL, both connection strings naming one database.
fn serving(url: &str, listen: &str) -> Running {
    serving_on("Postgres", url, url, listen)
}

/// The host started in plain text with every setting it reads.
/// `events` is what the provider's own key for its event store takes. The credentials are for
/// DynamoDB, and the other providers have no use for them.
fn serving_on(provider: &str, events: &str, read_models: &str, listen: &str) -> Running {
    let event_store = if provider == "DynamoDb" {
        EVENT_STORE_DYNAMODB_SERVICE_URL
    } else {
        EVENT_STORE_CONNECTION_STRING
    };
    Running::start(
        API,
        &[
            (EVENT_STORE_PROVIDER, OsStr::new(provider)),
            (event_store, OsStr::new(events)),
            (ACCESS_KEY, OsStr::new(CREDENTIAL)),
            (SECRET_KEY, OsStr::new(CREDENTIAL)),
            (READ_MODEL_CONNECTION_STRING, OsStr::new(read_models)),
            (FORWARDED_IDENTITY_SIGNING_SECRET, OsStr::new(SECRET)),
            (API_LISTEN_URL, OsStr::new(listen)),
        ],
    )
}

/// The address a ready line names, as `address=127.0.0.1:41234`.
fn address_in(line: &str) -> SocketAddr {
    let (_, after) = line
        .split_once("address=")
        .unwrap_or_else(|| panic!("no address in {line:?}"));
    after.split_whitespace().next().unwrap().parse().unwrap()
}

/// A self-signed certificate for `localhost` and its key, in files of their own that are removed
/// when the test is done with them.
struct IssuedFiles {
    directory: PathBuf,
    issued: CertifiedKey<KeyPair>,
    certificate: PathBuf,
    key: PathBuf,
}

impl IssuedFiles {
    fn new() -> Self {
        let directory = std::env::temp_dir().join(format!("api-process-{}", Uuid::new_v4()));
        std::fs::create_dir(&directory).unwrap();
        let issued = generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
        let certificate = directory.join("host.crt");
        std::fs::write(&certificate, issued.cert.pem()).unwrap();
        let key = directory.join("host.key");
        std::fs::write(&key, issued.signing_key.serialize_pem()).unwrap();
        Self {
            directory,
            issued,
            certificate,
            key,
        }
    }
}

impl Drop for IssuedFiles {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.directory).unwrap_or_default();
    }
}

/// Sends `request` over TLS to a host that must present `issued` for `localhost`, and reads the
/// answer until the host closes the connection.
fn exchange_over_tls(address: SocketAddr, issued: &CertifiedKey<KeyPair>, request: &str) -> String {
    let mut roots = rustls::RootCertStore::empty();
    roots.add(issued.cert.der().clone()).unwrap();
    let config = rustls::ClientConfig::builder_with_provider(Arc::new(ring()))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let localhost = ServerName::try_from("localhost").unwrap();
    let connection = rustls::ClientConnection::new(Arc::new(config), localhost).unwrap();
    let stream = TcpStream::connect(address).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(20)))
        .unwrap();
    let mut tls = rustls::StreamOwned::new(connection, stream);
    tls.write_all(request.as_bytes()).unwrap();
    let mut answer = String::new();
    tls.read_to_string(&mut answer).unwrap();
    answer
}

/// The provider the host speaks TLS with, which rustls deprecates for the post-quantum key
/// exchange it lacks (ADR 0010).
#[allow(
    deprecated,
    reason = "the host's own provider; ADR 0010 records the key exchange it lacks"
)]
fn ring() -> rustls::crypto::CryptoProvider {
    rustls::crypto::ring::default_provider()
}

/// Sends `request` on a connection of its own and reads whatever bytes come back until the host
/// closes it, or resets it.
fn exchange_bytes(address: SocketAddr, request: &str) -> Vec<u8> {
    let mut stream = TcpStream::connect(address).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(20)))
        .unwrap();
    stream.write_all(request.as_bytes()).unwrap();
    let mut answer = Vec::new();
    match stream.read_to_end(&mut answer) {
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::ConnectionReset => {}
        Err(error) => panic!("{error}"),
    }
    answer
}

/// Sends `request` on a connection of its own and reads the answer until the host closes it.
fn exchange(address: SocketAddr, request: &str) -> String {
    let mut stream = TcpStream::connect(address).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(20)))
        .unwrap();
    stream.write_all(request.as_bytes()).unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).unwrap();
    answer
}

/// A command signed for [`ADMIN`], sent under `key`.
fn post(address: SocketAddr, key: &str, body: &str) -> String {
    let identity = format!("{};Admin", ADMIN.simple());
    exchange(
        address,
        &format!(
            "POST /commands HTTP/1.1\r\nHost: api\r\nConnection: close\r\n\
             Content-Type: application/json\r\nContent-Length: {}\r\nIdempotency-Key: {key}\r\n\
             X-Forwarded-Identity: {identity}\r\nX-Forwarded-Identity-Signature: {}\r\n\r\n{body}",
            body.len(),
            signing_key().sign(&identity),
        ),
    )
}
