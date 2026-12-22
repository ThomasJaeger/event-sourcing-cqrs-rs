//! The workflow lock: one holder at a time for each key, across every host sharing the database
//! (ADR 0008).

use std::future::Future;

use crate::BoxError;

/// Serializes the work on one workflow instance: its deliveries, its timeouts and the commands
/// that name it, as C#'s `IWorkflowLock` does for an order.
///
/// A holder keeps its key until it releases the key or drops what it holds, and a second `hold`
/// of the same key waits until then. Keys are numbers every implementation derives the same way,
/// so a C# host and a Rust host sharing a database exclude each other. A holder must never hold
/// its own key a second time: it would wait for itself. Work that runs inside the lock says so
/// explicitly rather than taking it again.
pub trait WorkflowLock: Send + Sync {
    /// A held key. Releasing it, or dropping it, lets the next holder in.
    type Held: Send;

    fn hold(&self, key: i64) -> impl Future<Output = Result<Self::Held, LockError>> + Send;

    fn release(&self, held: Self::Held) -> impl Future<Output = Result<(), LockError>> + Send;
}

/// A borrowed lock is the lock, so a service can lend the one it owns.
impl<T: WorkflowLock> WorkflowLock for &T {
    type Held = T::Held;

    fn hold(&self, key: i64) -> impl Future<Output = Result<Self::Held, LockError>> + Send {
        T::hold(self, key)
    }

    fn release(&self, held: Self::Held) -> impl Future<Output = Result<(), LockError>> + Send {
        T::release(self, held)
    }
}

/// The lock could not be taken or let go. Nothing the lock guards has run, or everything it
/// guarded already has.
#[derive(Debug, thiserror::Error)]
#[error("the workflow lock failed")]
pub struct LockError(#[source] pub BoxError);
