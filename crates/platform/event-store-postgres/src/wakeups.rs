//! Waking a worker when a queue table gains a row, as C#'s `PostgresNotificationListener` does
//! for its outbox and delay-queue processors. Pattern from Chapter 8.

use std::sync::Arc;
use std::time::Duration;

use sqlx::postgres::{PgListener, PgPool};
use tokio::sync::Notify;
use tokio::task::JoinHandle;

/// The channel migration 0005's trigger notifies when an outbox row is inserted.
pub const OUTBOX_CHANNEL: &str = "outbox_pending";

/// The channel migration 0008's trigger notifies when a delayed command is scheduled.
pub const DELAY_QUEUE_CHANNEL: &str = "delayed_commands_pending";

/// How long a lost subscription waits before it subscribes again, as in C#.
const RESUBSCRIBE_DELAY: Duration = Duration::from_secs(1);

/// Wakes a worker when a trigger notifies its channel, and after an idle interval whether or not
/// one did.
///
/// A notification only shortens the wait. The idle interval bounds it when notifications stop,
/// while the subscription is being renewed or when a trigger is disabled, so a lost notification
/// costs latency and never work. A notification that arrives while the worker runs its batch is
/// kept, and the worker's next wait returns at once. The subscription holds one of the pool's
/// connections for as long as it lives.
#[derive(Debug)]
pub struct Wakeups {
    notified: Arc<Notify>,
    idle: Duration,
    listening: JoinHandle<()>,
}

impl Wakeups {
    /// Subscribes to `channel`. The first subscription must succeed, so a worker never starts
    /// without one. A connection lost later subscribes again in the background while the idle
    /// interval keeps waking the worker.
    pub async fn listen(pool: &PgPool, channel: &str, idle: Duration) -> Result<Self, sqlx::Error> {
        let mut listener = PgListener::connect_with(pool).await?;
        listener.listen(channel).await?;
        let notified = Arc::new(Notify::new());
        let listening = tokio::spawn(forward(listener, Arc::clone(&notified)));
        Ok(Self {
            notified,
            idle,
            listening,
        })
    }

    /// Returns at the first notification since the last return, or once the idle interval has
    /// passed.
    pub async fn next(&self) {
        tokio::select! {
            () = self.notified.notified() => {}
            () = tokio::time::sleep(self.idle) => {}
        }
    }
}

impl Drop for Wakeups {
    fn drop(&mut self) {
        self.listening.abort();
    }
}

// The listener lives in its own task because a receive dropped mid-reconnect can lose the
// listener's buffer. A `Notify` keeps one permit for a notification nobody waited for, so the
// worker's own wait can be dropped at any point.
async fn forward(mut listener: PgListener, notified: Arc<Notify>) {
    loop {
        match listener.recv().await {
            Ok(_) => notified.notify_one(),
            // The host is shutting down; there is nothing left to listen with.
            Err(sqlx::Error::PoolClosed) => return,
            Err(error) => {
                tracing::warn!(
                    error = %kernel::error_chain(&error),
                    "a LISTEN subscription was lost; the idle interval wakes the worker until it is renewed",
                );
                tokio::time::sleep(RESUBSCRIBE_DELAY).await;
            }
        }
    }
}
