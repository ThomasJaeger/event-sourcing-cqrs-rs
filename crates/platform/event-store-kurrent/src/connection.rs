//! One client for a host, replaced when it can no longer reach a server.

use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use kurrentdb::{Client, Credentials};

use crate::settings::{KurrentSettings, SettingsError};

/// A failure from the KurrentDB client. None of its messages holds a password: the settings keep
/// the credentials out of the string the client is made from (ADR 0015).
#[derive(Debug, thiserror::Error)]
pub enum KurrentError {
    #[error(transparent)]
    Settings(#[from] SettingsError),
    #[error("the KurrentDB client could not be made: {0}")]
    Client(String),
    #[error("the request to KurrentDB failed")]
    Operation(#[from] kurrentdb::Error),
    #[error("KurrentDB did not answer within {0:?}")]
    TimedOut(Duration),
    #[error("the log position {0} does not fit the global position every store shares")]
    PositionOutOfRange(u64),
    /// Reading on from the position would skip the second event.
    #[error("two events share the log position {0}, which cannot be read on from")]
    SharedPosition(i64),
    #[error("an event could not be written as JSON")]
    Json(#[from] serde_json::Error),
}

/// The connection every part of the adapter shares. A clone is the same connection.
///
/// The client reconnects by itself while it has reached a server once. Two of its states do not
/// end by themselves: a client whose first connection fails answers `Connection is closed` for
/// good, and on a cluster a client keeps to a node that has gone. After either, the next
/// operation gets a new client, so a host outlives a server that starts after it.
#[derive(Clone)]
pub struct KurrentConnection(Arc<Shared>);

struct Shared {
    settings: KurrentSettings,
    credentials: Option<Credentials>,
    current: Mutex<Current>,
}

struct Current {
    client: Option<Client>,
    /// Counts the clients made, so a failure reported late cannot drop a newer one.
    made: u64,
}

/// A client on loan for one operation.
pub(crate) struct Lease {
    pub(crate) client: Client,
    made: u64,
}

impl KurrentConnection {
    /// Makes the first client, which reads the certificate files and connects to nothing yet. Call
    /// it within a Tokio runtime, where the client keeps a task.
    pub fn new(settings: KurrentSettings) -> Result<Self, KurrentError> {
        let connection = Self(Arc::new(Shared {
            credentials: settings.credentials(),
            settings,
            current: Mutex::new(Current {
                client: None,
                made: 0,
            }),
        }));
        connection.lease()?;
        Ok(connection)
    }

    pub(crate) fn settings(&self) -> &KurrentSettings {
        &self.0.settings
    }

    pub(crate) fn credentials(&self) -> Option<Credentials> {
        self.0.credentials.clone()
    }

    pub(crate) fn lease(&self) -> Result<Lease, KurrentError> {
        let mut current = self.current();
        if let Some(client) = &current.client {
            return Ok(Lease {
                client: client.clone(),
                made: current.made,
            });
        }
        self.0.settings.check_certificates()?;
        // The report's own text: it wraps the certificate or key error the client met.
        let client = Client::new(self.0.settings.client().clone())
            .map_err(|report| KurrentError::Client(format!("{report:#}")))?;
        current.made += 1;
        current.client = Some(client.clone());
        Ok(Lease {
            client,
            made: current.made,
        })
    }

    /// Takes a client's error, and drops the client when it cannot recover from it.
    pub(crate) fn failed(&self, lease: &Lease, error: kurrentdb::Error) -> KurrentError {
        if self.is_lost_after(&error) {
            let mut current = self.current();
            if current.made == lease.made {
                current.client = None;
            }
        }
        KurrentError::Operation(error)
    }

    fn is_lost_after(&self, error: &kurrentdb::Error) -> bool {
        match error {
            kurrentdb::Error::ConnectionClosed | kurrentdb::Error::GrpcConnectionError(_) => true,
            // One node is worth going back to. In a cluster another node may lead by now.
            kurrentdb::Error::ServerError(_) => self.0.settings.is_cluster(),
            _ => false,
        }
    }

    // The guarded value is never left half written, so a panic elsewhere does not spoil it.
    fn current(&self) -> MutexGuard<'_, Current> {
        self.0
            .current
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

impl fmt::Debug for KurrentConnection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("KurrentConnection")
            .field(&self.0.settings)
            .finish()
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]
mod tests {
    use super::*;

    /// Whether the next operation gets another client after one fails with `error`.
    fn replaced_after(connection_string: &str, error: kurrentdb::Error) -> bool {
        let settings = KurrentSettings::parse(connection_string).unwrap();
        let connection = KurrentConnection::new(settings).unwrap();
        let lease = connection.lease().unwrap();
        connection.failed(&lease, error);
        connection.lease().unwrap().made != lease.made
    }

    #[tokio::test]
    async fn a_client_is_replaced_after_an_error_it_cannot_recover_from() {
        use kurrentdb::Error::{
            AccessDenied, ConnectionClosed, DeadlineExceeded, GrpcConnectionError, ServerError,
        };
        const NODE: &str = "esdb://localhost:2113?tls=false";
        const CLUSTER: &str = "esdb://localhost:2113,localhost:2114?tls=false";
        const DISCOVERED: &str = "esdb+discover://localhost:2113?tls=false";
        let unreachable = || {
            GrpcConnectionError(kurrentdb::GrpcConnectionError::MaxDiscoveryAttemptReached(
                1,
            ))
        };
        for url in [NODE, CLUSTER, DISCOVERED] {
            assert!(replaced_after(url, ConnectionClosed), "{url}");
            assert!(replaced_after(url, unreachable()), "{url}");
            assert!(!replaced_after(url, DeadlineExceeded), "{url}");
            assert!(!replaced_after(url, AccessDenied), "{url}");
        }
        // One node is worth going back to. In a cluster another node may lead by now.
        assert!(!replaced_after(NODE, ServerError("moved".to_owned())));
        assert!(replaced_after(CLUSTER, ServerError("moved".to_owned())));
        assert!(replaced_after(DISCOVERED, ServerError("moved".to_owned())));
    }

    #[tokio::test]
    async fn a_failure_reported_late_leaves_the_client_that_came_after_alone() {
        let settings = KurrentSettings::parse("esdb://localhost:2113?tls=false").unwrap();
        let connection = KurrentConnection::new(settings).unwrap();
        let first = connection.lease().unwrap();
        connection.failed(&first, kurrentdb::Error::ConnectionClosed);
        let second = connection.lease().unwrap();

        connection.failed(&first, kurrentdb::Error::ConnectionClosed);

        assert_eq!(connection.lease().unwrap().made, second.made);
    }
}
