//! The worker and a database that offers TLS. With no `sslmode` in its URL the worker negotiates
//! TLS, as Npgsql's default `Prefer` does for the C# hosts, and every connection it opens is
//! encrypted. Asked for `verify-full`, it refuses a certificate it has no reason to trust, and
//! says so when it cannot read the trust store at all. Needs Docker.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use std::ffi::OsStr;
use std::future::Future;
use std::time::Duration;

use kernel::SystemClock;
use process_testing::Running;
use sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions, PgSslMode};
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::{ContainerAsync, ImageExt};
use tokio::sync::oneshot;
use workers::{Config, EVENT_STORE_CONNECTION_STRING, READ_MODEL_CONNECTION_STRING, WorkerError};

/// The binary under test.
const WORKERS: &str = env!("CARGO_BIN_EXE_workers");

/// The Debian build of the C# tests' PostgreSQL version. It carries Debian's self-signed
/// "snakeoil" certificate, readable by the server, so the server offers TLS without a private
/// key in this repository.
const TLS_IMAGE_TAG: &str = "16.6";

const SERVE_TLS: [&str; 7] = [
    "postgres",
    "-c",
    "ssl=on",
    "-c",
    "ssl_cert_file=/etc/ssl/certs/ssl-cert-snakeoil.pem",
    "-c",
    "ssl_key_file=/etc/ssl/private/ssl-cert-snakeoil.key",
];

#[tokio::test(flavor = "multi_thread")]
async fn a_worker_encrypts_every_connection_to_a_database_that_offers_tls() {
    on_tls_postgres(|url, observer| async move {
        let config = config(&url);
        let (stop, stopped) = oneshot::channel::<()>();
        let running = tokio::spawn(async move {
            workers::run(&config, SystemClock, async move {
                stopped.await.unwrap_or_default();
            })
            .await
        });

        // Each lane's subscription holds a connection of its own, and its batches borrow the
        // pool's. Both kinds exist once the lanes have run a batch each.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        let connections = loop {
            let connections = worker_connections(&observer).await;
            let subscribed = connections
                .iter()
                .filter(|(query, _)| query.starts_with("LISTEN"))
                .count();
            if subscribed == 2 && connections.len() > subscribed {
                break connections;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the worker did not subscribe and run a batch within twenty seconds: \
                 {connections:?}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        stop.send(()).unwrap();
        running.await.unwrap().unwrap();

        assert!(
            connections.iter().all(|(_, encrypted)| *encrypted),
            "a worker connection is not encrypted: {connections:?}"
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_worker_asked_to_verify_the_server_refuses_a_certificate_it_does_not_trust() {
    on_tls_postgres(|url, _| async move {
        let config = config(&format!("{url}?sslmode=verify-full"));

        let outcome = tokio::time::timeout(
            Duration::from_secs(20),
            workers::run(&config, SystemClock, std::future::pending()),
        )
        .await
        .expect("the worker neither connected nor failed within twenty seconds");

        let refused = outcome.unwrap_err();
        assert!(matches!(refused, WorkerError::Connect(_)), "{refused:?}");
        let chain = kernel::error_chain(&refused);
        assert!(chain.contains("certificate"), "{chain}");
    })
    .await;
}

// sqlx checks the chain and not the name through rustls's process default provider, which this
// build has only because the host installs one. The binary is what installs it, so the binary is
// what runs here.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_worker_asked_to_verify_only_the_ca_connects_to_a_server_it_vouches_for() {
    on_tls_postgres(|url, observer| async move {
        // Debian's certificate is self-signed, so it is its own authority.
        let certificate: String =
            sqlx::query_scalar("SELECT pg_read_file('/etc/ssl/certs/ssl-cert-snakeoil.pem')")
                .fetch_one(&observer)
                .await
                .unwrap();
        let trusted = std::env::temp_dir().join(format!("workers-tls-{}.pem", std::process::id()));
        std::fs::write(&trusted, certificate).unwrap();
        let url = format!("{url}?sslmode=verify-ca&sslrootcert={}", trusted.display());

        let (status, output) = tokio::task::spawn_blocking(move || {
            let mut worker = Running::start(
                WORKERS,
                &[
                    (EVENT_STORE_CONNECTION_STRING, OsStr::new(&url)),
                    (READ_MODEL_CONNECTION_STRING, OsStr::new(&url)),
                ],
            );
            worker.wait_for("delivering stored events");
            worker.signal("TERM");
            (worker.exit_status(), worker.output())
        })
        .await
        .unwrap();
        std::fs::remove_file(&trusted).unwrap();

        assert_eq!(status.code(), Some(0), "{output}");
    })
    .await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_trust_store_the_worker_cannot_read_is_named_in_its_log() {
    on_tls_postgres(|url, _| async move {
        let url = format!("{url}?sslmode=verify-full");
        let (status, output) = tokio::task::spawn_blocking(move || {
            let mut worker = Running::start(
                WORKERS,
                &[
                    (EVENT_STORE_CONNECTION_STRING, OsStr::new(&url)),
                    (READ_MODEL_CONNECTION_STRING, OsStr::new(&url)),
                    // The trust store is read from here, and nothing is here.
                    ("SSL_CERT_FILE", OsStr::new("/nonexistent/trust-store.pem")),
                ],
            );
            (worker.exit_status(), worker.output())
        })
        .await
        .unwrap();

        assert_eq!(status.code(), Some(1), "{output}");
        // sqlx says this through `log`, which reaches the worker's output only through the bridge.
        assert!(
            output.contains("Error loading native certificates"),
            "{output}"
        );
    })
    .await;
}

// ---------------------------------------------------------------------------------------------
// Support
// ---------------------------------------------------------------------------------------------

/// Runs a check against a PostgreSQL that offers TLS, given the URL a worker is configured with
/// and a plaintext pool of the test's own, and removes the container whether or not the check
/// passed.
async fn on_tls_postgres<Fut>(check: impl FnOnce(String, PgPool) -> Fut)
where
    Fut: Future<Output = ()> + Send + 'static,
{
    let container: ContainerAsync<Postgres> = Postgres::default()
        .with_tag(TLS_IMAGE_TAG)
        .with_cmd(SERVE_TLS)
        .start()
        .await
        .expect("PostgreSQL should start");
    let host = container.get_host().await.unwrap().to_string();
    let port = container.get_host_port_ipv4(5432).await.unwrap();
    let observer = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(
            PgConnectOptions::new_without_pgpass()
                .host(&host)
                .port(port)
                .username("postgres")
                .password("postgres")
                .database("postgres")
                .ssl_mode(PgSslMode::Disable),
        )
        .await
        .expect("the observer should connect");
    let url = format!("postgres://postgres:postgres@{host}:{port}/postgres");

    let outcome = tokio::spawn(check(url, observer.clone())).await;
    observer.close().await;
    container.rm().await.expect("PostgreSQL should stop");
    if let Err(failure) = outcome {
        if failure.is_panic() {
            std::panic::resume_unwind(failure.into_panic());
        }
        panic!("{failure}");
    }
}

fn config(url: &str) -> Config {
    Config::read(|key| {
        [EVENT_STORE_CONNECTION_STRING, READ_MODEL_CONNECTION_STRING]
            .contains(&key)
            .then(|| url.to_owned())
    })
    .unwrap()
}

/// Every client connection but the observer's: the last statement each ran, and whether it is
/// encrypted.
async fn worker_connections(observer: &PgPool) -> Vec<(String, bool)> {
    sqlx::query_as(
        "SELECT a.query, s.ssl FROM pg_stat_activity a JOIN pg_stat_ssl s USING (pid) \
         WHERE a.backend_type = 'client backend' AND a.pid <> pg_backend_pid() \
         ORDER BY a.pid",
    )
    .fetch_all(observer)
    .await
    .unwrap()
}
