//! A bounded set of SQL Server sessions, where a session goes back for reuse only when the code
//! that held it says it ended cleanly (ADR 0014).
//!
//! tiberius leaves a session mid-response when a command times out or the future driving it is
//! dropped, and a session in that state answers the next command with the last one's tail. So a
//! session that is simply dropped is closed, never reused, and the server rolls back whatever
//! transaction it held and releases its locks. Only [`Session::release`] returns one to the pool,
//! and the adapters call it only after a commit or a rollback they saw succeed.

use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::net::TcpStream;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_util::compat::{Compat, TokioAsyncWriteCompatExt};

use crate::SqlServerSettings;

/// A tiberius client over a tokio TCP stream, the one kind of session the pool holds.
pub type Client = tiberius::Client<Compat<TcpStream>>;

/// Sessions to one SQL Server database, at most `max_sessions` at a time. Cloning shares the
/// sessions.
#[derive(Clone)]
pub struct SqlServerPool {
    shared: Arc<Shared>,
}

struct Shared {
    settings: SqlServerSettings,
    max_sessions: usize,
    slots: Arc<Semaphore>,
    idle: Mutex<Vec<Client>>,
}

/// A session taken from the pool. Dropping it closes it; [`Session::release`] keeps it.
pub struct Session {
    client: Client,
    shared: Arc<Shared>,
    slot: OwnedSemaphorePermit,
}

/// No session could be had.
#[derive(Debug, thiserror::Error)]
pub enum PoolError {
    #[error("no SQL Server session was free or could be opened within {} seconds", .0.as_secs())]
    TimedOut(Duration),
    #[error("could not reach SQL Server at {host}:{port}")]
    Connect {
        host: String,
        port: u16,
        #[source]
        source: std::io::Error,
    },
    #[error("SQL Server did not open a session")]
    Login(#[source] tiberius::error::Error),
    #[error("the SQL Server pool is closed")]
    Closed,
}

impl SqlServerPool {
    /// A pool that opens sessions as they are needed, up to `max_sessions` at once. Nothing
    /// connects until the first [`SqlServerPool::acquire`].
    pub fn new(settings: SqlServerSettings, max_sessions: usize) -> Self {
        Self {
            shared: Arc::new(Shared {
                settings,
                max_sessions,
                slots: Arc::new(Semaphore::new(max_sessions)),
                idle: Mutex::new(Vec::new()),
            }),
        }
    }

    pub fn settings(&self) -> &SqlServerSettings {
        &self.shared.settings
    }

    /// Takes a session: a free one that still answers, or a new one. Waiting for a free slot
    /// and opening a session share the `Connect Timeout`, as they do in SqlClient's `Open`.
    pub async fn acquire(&self) -> Result<Session, PoolError> {
        // On the heap, because tiberius's sign-in is a future of tens of kilobytes. Inline, every
        // async function above this one would hold it too, and a debug build overflowed a
        // two-megabyte thread that way.
        let checkout = Box::pin(self.checkout());
        match self.shared.settings.connect_timeout() {
            Some(limit) => tokio::time::timeout(limit, checkout)
                .await
                .map_err(|_| PoolError::TimedOut(limit))?,
            None => checkout.await,
        }
    }

    /// Takes no more sessions out, and closes the ones not in use. Sessions in use close when
    /// they are dropped or released.
    pub async fn close(&self) {
        self.shared.slots.close();
        let idle = std::mem::take(&mut *self.shared.lock_idle());
        for client in idle {
            // What was done stands whether or not the server hears the goodbye; a server that
            // misses it ends the session when the socket closes.
            client.close().await.unwrap_or_default();
        }
    }

    async fn checkout(&self) -> Result<Session, PoolError> {
        let slot = Arc::clone(&self.shared.slots)
            .acquire_owned()
            .await
            .map_err(|_| PoolError::Closed)?;
        while let Some(mut client) = self.pop_idle() {
            // A session the server ended while it sat idle fails here and is closed.
            let answered = match client.simple_query("SELECT 1").await {
                Ok(answer) => answer.into_results().await.is_ok(),
                Err(_) => false,
            };
            if answered {
                return Ok(self.session(client, slot));
            }
            tracing::debug!("an idle SQL Server session no longer answered; closed it");
        }
        let client = open(&self.shared.settings).await?;
        Ok(self.session(client, slot))
    }

    fn session(&self, client: Client, slot: OwnedSemaphorePermit) -> Session {
        Session {
            client,
            shared: Arc::clone(&self.shared),
            slot,
        }
    }

    fn pop_idle(&self) -> Option<Client> {
        self.shared.lock_idle().pop()
    }
}

impl Shared {
    fn lock_idle(&self) -> MutexGuard<'_, Vec<Client>> {
        // The list is only ever pushed and popped, so a holder that panicked left it whole.
        self.idle.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Session {
    pub fn client(&mut self) -> &mut Client {
        &mut self.client
    }

    /// Returns the session for reuse, or closes it when the pool has closed. Call it only when
    /// the session ended cleanly: its last command answered in full and no transaction is open.
    pub fn release(self) {
        let Self {
            client,
            shared,
            slot,
        } = self;
        let mut idle = shared.lock_idle();
        // `close` shuts the slots before it empties the list, so under the list's lock either
        // this sees the pool closed or `close` finds the session here.
        if !shared.slots.is_closed() {
            idle.push(client);
        }
        drop(idle);
        drop(slot);
    }
}

/// Opens a session: TCP to the host, then tiberius's handshake, TLS and login, which the
/// settings' `Connect Timeout` bounds as well.
async fn open(settings: &SqlServerSettings) -> Result<Client, PoolError> {
    let connect_failed = |source| PoolError::Connect {
        host: settings.host().to_owned(),
        port: settings.port(),
        source,
    };
    let tcp = TcpStream::connect((settings.host(), settings.port()))
        .await
        .map_err(connect_failed)?;
    tcp.set_nodelay(true).map_err(connect_failed)?;
    tiberius::Client::connect(settings.config().clone(), tcp.compat_write())
        .await
        .map_err(PoolError::Login)
}

impl fmt::Debug for SqlServerPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SqlServerPool")
            .field("settings", &self.shared.settings)
            .field("max_sessions", &self.shared.max_sessions)
            .field("free_slots", &self.shared.slots.available_permits())
            .finish_non_exhaustive()
    }
}

impl fmt::Debug for Session {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Session")
            .field("settings", &self.shared.settings)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]
mod tests {
    use super::*;

    #[test]
    fn a_caller_that_takes_a_session_does_not_carry_the_sign_in_on_its_own_stack() {
        let settings = SqlServerSettings::parse("Server=localhost;User Id=esrcq;Password=esrcq");
        let pool = SqlServerPool::new(settings.unwrap(), 1);

        let carried = size_of_val(&pool.acquire());

        // Every async function that awaits this one holds it, so its size is paid once per
        // caller, and an API request runs on a thread with two megabytes.
        let allowed = size_of::<Session>() + 512;
        assert!(carried <= allowed, "{carried} bytes, and {allowed} allowed");
    }
}
