//! The delay queue held in memory, for tests and demos.

use std::collections::BTreeMap;
use std::sync::{Mutex, MutexGuard};

use kernel::{
    BlankArgument, DelayQueue, DelayQueueError, DueCommand, DueCommands, RetryPolicy, RunDue,
    ScheduledCommand, StreamId, Timestamp,
};

/// The most commands one [`DueCommands::run_due`] call takes, as in C#.
const BATCH_SIZE: usize = 100;

/// A delay queue behind the same ports as the PostgreSQL one, with C#'s batch size, retry curve
/// and quarantine.
#[derive(Debug)]
pub struct InMemoryDelayQueue {
    rows: Mutex<Rows>,
    policy: RetryPolicy,
    jitter: fn() -> f64,
}

/// Where one scheduled command stands.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Standing {
    /// Waiting for its instant, or for its next attempt after a failure.
    Pending,
    /// Taken by a running batch.
    Running,
    Dispatched {
        at: Timestamp,
    },
    Cancelled {
        reason: String,
    },
}

/// One scheduled command as the queue holds it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DelayedCommand {
    pub id: i64,
    pub command: ScheduledCommand,
    pub standing: Standing,
    pub attempts: u32,
    pub next_attempt_at: Option<Timestamp>,
    pub last_error: Option<String>,
}

/// A command the queue gave up on, as C# keeps it in `delayed_commands_quarantine`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Quarantined {
    pub id: i64,
    pub command: ScheduledCommand,
    pub attempts: u32,
    pub final_error: String,
    pub quarantined_at: Timestamp,
}

#[derive(Debug, Default)]
struct Rows {
    next_id: i64,
    live: BTreeMap<i64, DelayedCommand>,
    quarantined: Vec<Quarantined>,
}

impl Default for InMemoryDelayQueue {
    fn default() -> Self {
        Self::new(RetryPolicy::CSHARP, kernel::retry::jitter)
    }
}

impl InMemoryDelayQueue {
    /// A queue with its own retry curve and jitter source, so a test can pin both.
    pub fn new(policy: RetryPolicy, jitter: fn() -> f64) -> Self {
        Self {
            rows: Mutex::new(Rows::default()),
            policy,
            jitter,
        }
    }

    /// Every command the queue still holds, in the order it was scheduled.
    pub fn commands(&self) -> Result<Vec<DelayedCommand>, DelayQueueError> {
        Ok(self.rows()?.live.values().cloned().collect())
    }

    /// Every command the queue gave up on, in the order it gave up.
    pub fn quarantined(&self) -> Result<Vec<Quarantined>, DelayQueueError> {
        Ok(self.rows()?.quarantined.clone())
    }

    fn rows(&self) -> Result<MutexGuard<'_, Rows>, DelayQueueError> {
        self.rows
            .lock()
            .map_err(|_| DelayQueueError("the in-memory delay queue is poisoned".into()))
    }

    /// Takes the due commands, as C#'s `SELECT ... FOR UPDATE SKIP LOCKED` takes their rows.
    fn claim_due(&self, now: Timestamp) -> Result<Vec<DueCommand>, DelayQueueError> {
        let mut rows = self.rows()?;
        let mut due: Vec<&mut DelayedCommand> = rows
            .live
            .values_mut()
            .filter(|held| {
                held.standing == Standing::Pending
                    && held.command.fire_at <= now
                    && held.next_attempt_at.is_none_or(|next| next <= now)
            })
            .collect();
        due.sort_by_key(|held| (held.command.fire_at, held.id));
        Ok(due
            .into_iter()
            .take(BATCH_SIZE)
            .map(|held| {
                held.standing = Standing::Running;
                DueCommand {
                    id: held.id,
                    attempts: held.attempts,
                    command: held.command.clone(),
                }
            })
            .collect())
    }

    fn finish(
        &self,
        due: &DueCommand,
        outcome: Result<(), String>,
        now: Timestamp,
    ) -> Result<(), DelayQueueError> {
        let mut rows = self.rows()?;
        let Some(held) = rows.live.get_mut(&due.id) else {
            return Err(DelayQueueError(
                format!("delayed command {} vanished while it ran", due.id).into(),
            ));
        };
        let error = match outcome {
            Ok(()) => {
                held.standing = Standing::Dispatched { at: now };
                return Ok(());
            }
            Err(error) => error,
        };
        let attempts = held.attempts.saturating_add(1);
        held.attempts = attempts;
        held.next_attempt_at = Some(
            self.policy
                .next_attempt(attempts, now, (self.jitter)())
                .map_err(|error| DelayQueueError(Box::new(error)))?,
        );
        held.last_error = Some(error.clone());
        held.standing = Standing::Pending;
        if self.policy.gives_up_after(attempts) {
            let command = held.command.clone();
            rows.live.remove(&due.id);
            rows.quarantined.push(Quarantined {
                id: due.id,
                command,
                attempts,
                final_error: error,
                quarantined_at: now,
            });
        }
        Ok(())
    }

    /// A batch that ends early, its task cancelled, leaves what it had not finished due again,
    /// as a rolled-back transaction releases its rows.
    fn release_unfinished(&self, claimed: &[DueCommand]) {
        let Ok(mut rows) = self.rows.lock() else {
            return;
        };
        for due in claimed {
            if let Some(held) = rows.live.get_mut(&due.id)
                && held.standing == Standing::Running
            {
                held.standing = Standing::Pending;
            }
        }
    }
}

impl DelayQueue for InMemoryDelayQueue {
    async fn schedule(&self, command: &ScheduledCommand) -> Result<(), DelayQueueError> {
        BlankArgument::check("step", &command.step)?;
        let mut rows = self.rows()?;
        rows.next_id = rows.next_id.saturating_add(1);
        let id = rows.next_id;
        rows.live.insert(
            id,
            DelayedCommand {
                id,
                command: command.clone(),
                standing: Standing::Pending,
                attempts: 0,
                next_attempt_at: None,
                last_error: None,
            },
        );
        Ok(())
    }

    async fn cancel(
        &self,
        scheduled_by: &StreamId,
        step: &str,
        reason: &str,
    ) -> Result<bool, DelayQueueError> {
        BlankArgument::check("step", step)?;
        BlankArgument::check("reason", reason)?;
        let mut rows = self.rows()?;
        let mut cancelled = false;
        for held in rows.live.values_mut() {
            if held.standing == Standing::Pending
                && held.command.scheduled_by == *scheduled_by
                && held.command.step == step
            {
                held.standing = Standing::Cancelled {
                    reason: reason.to_owned(),
                };
                cancelled = true;
            }
        }
        Ok(cancelled)
    }
}

impl DueCommands for InMemoryDelayQueue {
    async fn run_due<R: RunDue>(
        &self,
        now: Timestamp,
        runner: &R,
    ) -> Result<usize, DelayQueueError> {
        let claimed = self.claim_due(now)?;
        let batch = Batch {
            queue: self,
            claimed: &claimed,
        };
        for due in &claimed {
            let outcome = runner
                .run(due)
                .await
                .map_err(|error| kernel::error_chain(&*error));
            self.finish(due, outcome, now)?;
        }
        drop(batch);
        Ok(claimed.len())
    }
}

/// Lets go of a batch's unfinished commands however the batch ends.
struct Batch<'q> {
    queue: &'q InMemoryDelayQueue,
    claimed: &'q [DueCommand],
}

impl Drop for Batch<'_> {
    fn drop(&mut self) {
        self.queue.release_unfinished(self.claimed);
    }
}
