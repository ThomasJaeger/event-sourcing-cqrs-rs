//! The two databases a host on DynamoDB runs on, each in a container: LocalStack for the events,
//! and a migrated PostgreSQL 16 for everything else (ADR 0016). For the tests of the adapter, the
//! service and the hosts; only ever a dev-dependency (ADR 0005).
//!
//! LocalStack runs as C#'s fixture runs it, on the version C# pins. One serves any number of
//! tables, and a table is a whole event store, so each test names one of its own.
//!
//! A host finds its credentials where every AWS tool does, so a test that runs one in its own
//! process needs them in that process's environment: [`signed_in`].

#![allow(
    clippy::expect_used,
    reason = "test support: a broken assumption fails the test that relied on it, at its step"
)]

mod table;

use std::fmt;
use std::process::Command;

use postgres_testing::{TestDatabase, TestDatabaseError};
use testcontainers_modules::testcontainers::core::{ContainerPort, WaitFor};
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::{
    ContainerAsync, GenericImage, ImageExt, TestcontainersError,
};

/// The C# tests' image.
pub const IMAGE: &str = "localstack/localstack";

/// The C# tests' image tag, the last that starts without a license.
pub const IMAGE_TAG: &str = "4.14.0";

/// The variables the AWS tools read a key from.
pub const ACCESS_KEY: &str = "AWS_ACCESS_KEY_ID";
pub const SECRET_KEY: &str = "AWS_SECRET_ACCESS_KEY";

/// What LocalStack takes for an access key and for a secret key. It accepts any pair and keeps one
/// set of tables per region.
pub const CREDENTIAL: &str = "test";

pub use table::{Item, Table};

const PORT: ContainerPort = ContainerPort::Tcp(4566);

#[derive(Debug, thiserror::Error)]
pub enum TestDynamoDbError {
    #[error("the LocalStack container failed")]
    Container(#[from] TestcontainersError),
    #[error(transparent)]
    Postgres(#[from] TestDatabaseError),
}

/// Whether this process has LocalStack's credentials in its environment. When it has not, `test`,
/// the calling test's name, runs in a process that has, and this answers `false` once it passed.
///
/// A process cannot change its own environment once it has more than one thread, and a developer's
/// real credentials must never reach a test, so the test runs again rather than borrow either.
///
/// # Panics
///
/// When the test fails there, or no test there has that name.
pub fn signed_in(test: &str) -> bool {
    if std::env::var(ACCESS_KEY).is_ok_and(|key| key == CREDENTIAL) {
        return true;
    }
    let binary = std::env::current_exe().expect("a test binary should know its path");
    let ran = Command::new(binary)
        .args([test, "--exact", "--nocapture"])
        .env(ACCESS_KEY, CREDENTIAL)
        .env(SECRET_KEY, CREDENTIAL)
        .output()
        .expect("the test binary should start again");
    let said = String::from_utf8_lossy(&ran.stdout);
    assert!(
        ran.status.success() && said.contains("test result: ok. 1 passed"),
        "{test}, run with credentials: {}\n{said}\n{}",
        ran.status,
        String::from_utf8_lossy(&ran.stderr)
    );
    false
}

/// LocalStack in a container, serving DynamoDB alone.
pub struct LocalStack {
    container: ContainerAsync<GenericImage>,
    service_url: String,
}

impl LocalStack {
    pub async fn start() -> Result<Self, TestDynamoDbError> {
        let container = GenericImage::new(IMAGE, IMAGE_TAG)
            .with_exposed_port(PORT)
            .with_wait_for(WaitFor::message_on_stdout("Ready."))
            .with_env_var("SERVICES", "dynamodb")
            // Kept in files, the tables wait for the disk after every row, up to a second for a
            // batch.
            .with_env_var("DYNAMODB_IN_MEMORY", "1")
            .start()
            .await?;
        let host = container.get_host().await?;
        let port = container.get_host_port_ipv4(PORT).await?;
        Ok(Self {
            container,
            service_url: format!("http://{host}:{port}"),
        })
    }

    /// The service URL, as an operator hands it to a host.
    pub fn service_url(&self) -> &str {
        &self.service_url
    }

    /// Stops every process in the container, so a connection is taken and never answered.
    pub async fn freeze(&self) -> Result<(), TestDynamoDbError> {
        Ok(self.container.pause().await?)
    }

    /// Lets a container [`LocalStack::freeze`] stopped go on.
    pub async fn thaw(&self) -> Result<(), TestDynamoDbError> {
        Ok(self.container.unpause().await?)
    }

    /// Removes the container. Call it whether or not the test passed, so a failing run leaves no
    /// container behind.
    pub async fn stop(self) -> Result<(), TestDynamoDbError> {
        Ok(self.container.rm().await?)
    }
}

impl fmt::Debug for LocalStack {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalStack")
            .field("container", &self.container.id())
            .field("service_url", &self.service_url)
            .finish()
    }
}

/// LocalStack and a PostgreSQL 16 with every migration applied, each in its own container.
#[derive(Debug)]
pub struct TestDatabases {
    dynamodb: LocalStack,
    postgres: TestDatabase,
}

impl TestDatabases {
    pub async fn start() -> Result<Self, TestDynamoDbError> {
        let (dynamodb, postgres) = tokio::join!(LocalStack::start(), TestDatabase::start());
        Ok(Self {
            dynamodb: dynamodb?,
            postgres: postgres?,
        })
    }

    /// The event store.
    pub fn dynamodb(&self) -> &LocalStack {
        &self.dynamodb
    }

    /// The database of the read models, the keys and the delay queue.
    pub fn postgres(&self) -> &TestDatabase {
        &self.postgres
    }

    /// Removes both containers. Call it whether or not the test passed.
    pub async fn stop(self) -> Result<(), TestDynamoDbError> {
        self.dynamodb.stop().await?;
        self.postgres.stop().await?;
        Ok(())
    }
}
