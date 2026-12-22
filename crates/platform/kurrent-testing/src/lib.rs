//! The two databases a host on KurrentDB runs on, each in a container: a single KurrentDB node for
//! the events, and a migrated PostgreSQL 16 for everything else (ADR 0015). For the tests of the
//! adapter, the service and the hosts; only ever a dev-dependency (ADR 0005).
//!
//! The node runs as C#'s fixture runs it, without TLS and in memory, on the version C# pins. Its
//! `$all` log is one per node, so a test that reads the whole log needs a node of its own.

use std::fmt;
use std::net::TcpListener;

use postgres_testing::{TestDatabase, TestDatabaseError};
use testcontainers_modules::testcontainers::core::{ContainerPort, WaitFor};
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::{
    ContainerAsync, GenericImage, ImageExt, TestcontainersError,
};

/// The C# tests' KurrentDB image.
pub const IMAGE: &str = "kurrentplatform/kurrentdb";

/// The C# tests' KurrentDB image tag, and the oldest version either edition is tested on.
pub const IMAGE_TAG: &str = "26.0.2";

const PORT: ContainerPort = ContainerPort::Tcp(2113);

#[derive(Debug, thiserror::Error)]
pub enum TestNodeError {
    #[error("the KurrentDB container failed")]
    Container(#[from] TestcontainersError),
    #[error("no free port for the KurrentDB container")]
    Port(#[from] std::io::Error),
    #[error(transparent)]
    Postgres(#[from] TestDatabaseError),
}

/// One KurrentDB node in a container.
pub struct KurrentNode {
    container: ContainerAsync<GenericImage>,
    connection_string: String,
}

impl KurrentNode {
    /// A node that keeps its log in memory.
    pub async fn start() -> Result<Self, TestNodeError> {
        let container = GenericImage::new(IMAGE, IMAGE_TAG)
            .with_exposed_port(PORT)
            .with_wait_for(serving())
            .with_cmd(["--insecure", "--mem-db"])
            .start()
            .await?;
        Self::reached(container).await
    }

    /// A node that keeps its log on the container's disk and answers on one port for good, so it
    /// can be stopped and started again under its clients.
    pub async fn start_restartable() -> Result<Self, TestNodeError> {
        // Docker hands a stopped container another free port when it starts again, so the port is
        // chosen here. The listener lets go of it as the container takes it.
        let port = TcpListener::bind("127.0.0.1:0")?.local_addr()?.port();
        let container = GenericImage::new(IMAGE, IMAGE_TAG)
            .with_wait_for(serving())
            .with_cmd(["--insecure"])
            .with_mapped_port(port, PORT)
            .start()
            .await?;
        Self::reached(container).await
    }

    /// A node that takes TLS connections alone, on a certificate it makes for itself, and asks for
    /// credentials: `admin` and `changeit`, the ones a new node starts with. Its connection string
    /// signs in with them and trusts any certificate.
    pub async fn start_secure() -> Result<Self, TestNodeError> {
        let container = GenericImage::new(IMAGE, IMAGE_TAG)
            .with_exposed_port(PORT)
            .with_wait_for(serving())
            .with_cmd(["--dev", "--mem-db"])
            // It keeps the certificate in its home, which the image does not let it write to.
            .with_env_var("HOME", "/tmp")
            .start()
            .await?;
        let mut node = Self::reached(container).await?;
        node.connection_string = node
            .connection_string
            .replace("esdb://", "esdb://admin:changeit@")
            .replace("tls=false", "tlsVerifyCert=false");
        Ok(node)
    }

    async fn reached(container: ContainerAsync<GenericImage>) -> Result<Self, TestNodeError> {
        let host = container.get_host().await?;
        let port = container.get_host_port_ipv4(PORT).await?;
        Ok(Self {
            container,
            connection_string: format!("esdb://{host}:{port}?tls=false"),
        })
    }

    /// The node's connection string, as an operator hands it to a host.
    pub fn connection_string(&self) -> &str {
        &self.connection_string
    }

    /// Stops the node and keeps its container.
    pub async fn pause(&self) -> Result<(), TestNodeError> {
        Ok(self.container.stop().await?)
    }

    /// Starts a node [`KurrentNode::pause`] stopped, and returns when its container runs, a few
    /// seconds before it serves.
    pub async fn resume(&self) -> Result<(), TestNodeError> {
        Ok(self.container.start().await?)
    }

    /// Removes the container. Call it whether or not the test passed, so a failing run leaves no
    /// container behind.
    pub async fn stop(self) -> Result<(), TestNodeError> {
        Ok(self.container.rm().await?)
    }
}

/// The line a node logs when it has elected itself and takes appends.
fn serving() -> WaitFor {
    WaitFor::message_on_stdout("IS LEADER... SPARTA!")
}

impl fmt::Debug for KurrentNode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KurrentNode")
            .field("container", &self.container.id())
            .field("connection_string", &self.connection_string)
            .finish()
    }
}

/// A KurrentDB node and a PostgreSQL 16 with every migration applied, each in its own container.
#[derive(Debug)]
pub struct TestDatabases {
    kurrent: KurrentNode,
    postgres: TestDatabase,
}

impl TestDatabases {
    pub async fn start() -> Result<Self, TestNodeError> {
        let (kurrent, postgres) = tokio::join!(KurrentNode::start(), TestDatabase::start());
        Ok(Self {
            kurrent: kurrent?,
            postgres: postgres?,
        })
    }

    /// The event store.
    pub fn kurrent(&self) -> &KurrentNode {
        &self.kurrent
    }

    /// The database of the read models, the keys and the delay queue.
    pub fn postgres(&self) -> &TestDatabase {
        &self.postgres
    }

    /// Removes both containers. Call it whether or not the test passed.
    pub async fn stop(self) -> Result<(), TestNodeError> {
        self.kurrent.stop().await?;
        self.postgres.stop().await?;
        Ok(())
    }
}
