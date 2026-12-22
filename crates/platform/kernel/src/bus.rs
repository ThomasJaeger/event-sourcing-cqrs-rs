//! The in-process bus appended events are handed to (ADR 0008), and the checkpoint a feed without
//! an outbox keeps (ADR 0015). Pattern from Chapter 8.

use std::future::Future;

use crate::record::RelayedEvent;
use crate::store::BoxError;

/// Where an outbox relay hands each appended event, in the order the log holds them: the host's
/// in-process bus, which gives it to every read model and then to every workflow (C#'s
/// `IMessageDispatcher`).
///
/// A relay offers an event again after a failure, and again after a batch that ended early, so
/// a bus takes a second offer of an event without doing its work twice. The read models'
/// checkpoints and the workflows' keys make that so. Nothing after a refused event is offered
/// until the bus takes it.
pub trait EventBus: Send + Sync {
    fn publish(&self, event: &RelayedEvent) -> impl Future<Output = Result<(), BoxError>> + Send;
}

/// How far a feed that keeps no outbox has delivered the log to the bus. The read models' database
/// holds it beside their own checkpoints (C#'s `ICheckpointStore`, for the subscription).
///
/// A position never moves back. The feed resumes after the stored one, so an event delivered but
/// not yet recorded is offered again.
pub trait DispatchCheckpoint: Send + Sync {
    /// The last position recorded, zero before the first.
    fn position(&self) -> impl Future<Output = Result<i64, BoxError>> + Send;

    /// Records that the bus took the event at `position`, and when.
    fn delivered(&self, position: i64) -> impl Future<Output = Result<(), BoxError>> + Send;

    /// Records that the log holds nothing to deliver up to `position`. It delivered nothing, so it
    /// leaves the time of the last delivery alone.
    fn passed(&self, position: i64) -> impl Future<Output = Result<(), BoxError>> + Send;
}
