//! The two databases a host on SQL Server runs on, each in a container with its migrations
//! applied: SQL Server 2019 for the event store and the tables written with it, and PostgreSQL 16
//! for the read models (ADR 0014). For the tests of the service and the hosts that compose them;
//! only ever a dev-dependency (ADR 0005).
//!
//! 2019 is the oldest version the schema runs on and the one C#'s tests use. The database has
//! `READ_COMMITTED_SNAPSHOT` on, as C#'s fixture sets it and Azure SQL defaults to.

use std::fmt;

use event_store_sqlserver::{
    MigrationError, PoolError, SettingsError, SqlServerPool, SqlServerSettings, migrate,
};
use postgres_testing::{TestDatabase, TestDatabaseError};
use testcontainers_modules::mssql_server::MssqlServer;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::{ContainerAsync, ImageExt, TestcontainersError};

/// The C# tests' SQL Server image tag.
pub const IMAGE_TAG: &str = "2019-latest";

const DATABASE: &str = "events";

#[derive(Debug, thiserror::Error)]
pub enum TestDatabasesError {
    #[error("the SQL Server container failed")]
    Container(#[from] TestcontainersError),
    #[error(transparent)]
    Postgres(#[from] TestDatabaseError),
    #[error("the connection string made for the container does not read")]
    Settings(#[from] SettingsError),
    #[error("could not connect to the SQL Server container")]
    Connect(#[from] PoolError),
    #[error("the database could not be made")]
    Create(#[source] event_store_sqlserver::SqlError),
    #[error("the SQL Server migrations did not apply")]
    Migrate(#[from] MigrationError),
}

/// SQL Server 2019 and PostgreSQL 16, each in its own container, every migration applied.
pub struct TestDatabases {
    container: ContainerAsync<MssqlServer>,
    sqlserver: SqlServerPool,
    connection_string: String,
    postgres: TestDatabase,
}

impl TestDatabases {
    pub async fn start() -> Result<Self, TestDatabasesError> {
        let (container, postgres) = tokio::join!(
            MssqlServer::default()
                .with_accept_eula()
                .with_tag(IMAGE_TAG)
                .start(),
            TestDatabase::start(),
        );
        let (container, postgres) = (container?, postgres?);
        let host = container.get_host().await?;
        let port = container.get_host_port_ipv4(1433).await?;
        let signed_in_to = |database: &str| {
            format!(
                "Server={host},{port};Database={database};User Id=sa;Password={};\
                 TrustServerCertificate=True",
                MssqlServer::DEFAULT_SA_PASSWORD
            )
        };
        create_database(&signed_in_to("master")).await?;
        let connection_string = signed_in_to(DATABASE);
        let sqlserver = SqlServerPool::new(SqlServerSettings::parse(&connection_string)?, 8);
        migrate(&sqlserver).await?;
        Ok(Self {
            container,
            sqlserver,
            connection_string,
            postgres,
        })
    }

    /// The event store's database.
    pub fn sqlserver(&self) -> &SqlServerPool {
        &self.sqlserver
    }

    /// The event store's connection string, as an operator hands it to a host. Its password is
    /// the container's throwaway one.
    pub fn connection_string(&self) -> &str {
        &self.connection_string
    }

    /// The read models' database.
    pub fn postgres(&self) -> &TestDatabase {
        &self.postgres
    }

    /// Closes the pools and removes both containers. Call it whether or not the test passed, so a
    /// failing run leaves no container behind.
    pub async fn stop(self) -> Result<(), TestDatabasesError> {
        self.sqlserver.close().await;
        self.container.rm().await?;
        self.postgres.stop().await?;
        Ok(())
    }
}

async fn create_database(master: &str) -> Result<(), TestDatabasesError> {
    let pool = SqlServerPool::new(SqlServerSettings::parse(master)?, 1);
    let mut session = pool.acquire().await?;
    for sql in [
        format!("CREATE DATABASE [{DATABASE}]"),
        format!(
            "ALTER DATABASE [{DATABASE}] SET READ_COMMITTED_SNAPSHOT ON WITH ROLLBACK IMMEDIATE"
        ),
    ] {
        async {
            session
                .client()
                .simple_query(sql)
                .await?
                .into_results()
                .await
        }
        .await
        .map_err(|error| TestDatabasesError::Create(error.into()))?;
    }
    session.release();
    pool.close().await;
    Ok(())
}

impl fmt::Debug for TestDatabases {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TestDatabases")
            .field("sqlserver", &self.container.id())
            .field("postgres", &self.postgres)
            .finish_non_exhaustive()
    }
}
