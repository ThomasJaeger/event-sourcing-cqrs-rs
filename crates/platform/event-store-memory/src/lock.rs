//! The workflow lock held in memory, for tests and demos.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};

use kernel::{LockError, WorkflowLock};
use tokio::sync::{Mutex as KeyMutex, OwnedMutexGuard};

/// A workflow lock that excludes holders within one process, behind the same port as the
/// PostgreSQL one. A key's entry is dropped when its last holder releases it.
#[derive(Debug, Default)]
pub struct InMemoryWorkflowLock {
    keys: Mutex<Keys>,
    /// Every key taken, in the order it was taken, when the lock was built to record them.
    ledger: Option<Mutex<Vec<i64>>>,
}

/// Each key's own mutex, which its holder and its waiters share.
type Keys = HashMap<i64, Arc<KeyMutex<()>>>;

/// One held key of an [`InMemoryWorkflowLock`].
#[derive(Debug)]
pub struct HeldKey {
    key: i64,
    guard: OwnedMutexGuard<()>,
}

impl InMemoryWorkflowLock {
    /// A lock that also records every key it hands out, so a test can see what a run locked.
    pub fn recording() -> Self {
        Self {
            keys: Mutex::default(),
            ledger: Some(Mutex::default()),
        }
    }

    /// Every key held so far, in the order it was taken. Empty unless the lock was built by
    /// [`InMemoryWorkflowLock::recording`].
    pub fn taken(&self) -> Result<Vec<i64>, LockError> {
        match &self.ledger {
            Some(ledger) => Ok(ledger.lock().map_err(|_| poisoned())?.clone()),
            None => Ok(Vec::new()),
        }
    }

    fn keys(&self) -> Result<MutexGuard<'_, Keys>, LockError> {
        self.keys.lock().map_err(|_| poisoned())
    }
}

fn poisoned() -> LockError {
    LockError("the in-memory workflow lock's table is poisoned".into())
}

impl WorkflowLock for InMemoryWorkflowLock {
    type Held = HeldKey;

    async fn hold(&self, key: i64) -> Result<HeldKey, LockError> {
        let mutex = Arc::clone(self.keys()?.entry(key).or_default());
        let guard = mutex.lock_owned().await;
        if let Some(ledger) = &self.ledger {
            ledger.lock().map_err(|_| poisoned())?.push(key);
        }
        Ok(HeldKey { key, guard })
    }

    async fn release(&self, held: HeldKey) -> Result<(), LockError> {
        let HeldKey { key, guard } = held;
        drop(guard);
        // Only the table refers to the key's mutex once nobody holds it or waits for it.
        let mut keys = self.keys()?;
        if keys
            .get(&key)
            .is_some_and(|mutex| Arc::strong_count(mutex) == 1)
        {
            keys.remove(&key);
        }
        Ok(())
    }
}
