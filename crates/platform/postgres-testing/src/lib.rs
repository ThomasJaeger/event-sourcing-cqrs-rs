//! A migrated PostgreSQL 16 in a container, for the tests of crates that read or write the
//! shared schema: read models, and later the hosts. Only ever a dev-dependency (ADR 0005).
//!
//! The image is the one the C# tests run, and the migrations are the shared ones, applied by the
//! same runner a host uses. The cluster's default collation is ICU's `en-US` rather than the
//! image's byte order, so row order that depends on the database's collation fails a test.

use std::fmt;

use event_store_postgres::{MigrationError, migrate};
use sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions};
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::{ContainerAsync, ImageExt, TestcontainersError};

/// The C# tests' PostgreSQL image tag.
pub const IMAGE_TAG: &str = "16.6-alpine";

/// The cluster's default collation: ICU's `en-US`, which does not sort by byte. The image's own
/// default, `en_US.utf8` under musl, does, and so would hide a query whose row order rests on the
/// database's collation instead of one it names. Production databases often run a collation like
/// this one.
pub const INITDB_ARGS: &str = "--locale-provider=icu --icu-locale=en-US";

#[derive(Debug, thiserror::Error)]
pub enum TestDatabaseError {
    #[error("the PostgreSQL container failed")]
    Container(#[from] TestcontainersError),
    #[error("could not connect to the PostgreSQL container")]
    Connect(#[from] sqlx::Error),
    #[error("the migrations did not apply")]
    Migrate(#[from] MigrationError),
}

/// PostgreSQL 16 in its own container, every migration applied.
pub struct TestDatabase {
    container: ContainerAsync<Postgres>,
    pool: PgPool,
    url: String,
}

impl TestDatabase {
    pub async fn start() -> Result<Self, TestDatabaseError> {
        let container = Postgres::default()
            .with_tag(IMAGE_TAG)
            .with_env_var("POSTGRES_INITDB_ARGS", INITDB_ARGS)
            .start()
            .await?;
        let host = container.get_host().await?.to_string();
        let port = container.get_host_port_ipv4(5432).await?;
        let options = PgConnectOptions::new_without_pgpass()
            .host(&host)
            .port(port)
            .username("postgres")
            .password("postgres")
            .database("postgres");
        let pool = PgPoolOptions::new()
            .max_connections(8)
            .connect_with(options)
            .await?;
        migrate(&pool).await?;
        let url = format!("postgres://postgres:postgres@{host}:{port}/postgres");
        Ok(Self {
            container,
            pool,
            url,
        })
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// The database's URL, as an operator hands it to a host. Its password is the container's
    /// throwaway one.
    pub fn url(&self) -> &str {
        &self.url
    }

    /// Closes the pool and removes the container. Call it whether or not the test passed, so a
    /// failing run leaves no container behind.
    pub async fn stop(self) -> Result<(), TestDatabaseError> {
        self.pool.close().await;
        self.container.rm().await?;
        Ok(())
    }
}

impl fmt::Debug for TestDatabase {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TestDatabase")
            .field("container", &self.container.id())
            .finish_non_exhaustive()
    }
}
