//! What a worker has left to do, as `workers --status` reads it from the event store a host runs
//! on: the C# reference's `DispatchHealth` and `ScheduleHealth`, which its `Domain.Abstractions`
//! declares beside the readers each event store implements (ADR 0013). Pattern from Chapter 17.

use crate::time::Timestamp;

/// What the outbox relay, or the feed in its place, has left to deliver. The members are C#'s
/// `DispatchHealth`, each as nullable as it is there.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DispatchHealth {
    /// What the report read, in C#'s words for it, such as `PostgreSQL outbox`.
    pub source: &'static str,
    /// The global position of the head: the first unsent row in the order rows were enqueued,
    /// or the first event past the subscription's checkpoint.
    pub pending_position: Option<i64>,
    /// When the head was enqueued, by the server's clock.
    pub pending_since: Option<Timestamp>,
    /// The latest time any row was sent.
    pub last_success: Option<Timestamp>,
    /// The rows in the quarantine, each a barrier every later row waits behind. `None` for a
    /// subscription, which has no quarantine to count: it retries a refused event until it lands.
    pub quarantined: Option<i64>,
    /// The offers the bus has refused the head so far.
    pub attempts: Option<i32>,
    /// When the head is offered again, while it waits out a backoff.
    pub retry_at: Option<Timestamp>,
    /// The read gave up before it could say whether anything waits, or since when. Only DynamoDB's
    /// can: it looks through a bounded part of the log.
    pub incomplete: bool,
}

/// What the delay queue has let fall due. The members are C#'s `ScheduleHealth`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScheduleHealth {
    /// The commands due and neither run nor cancelled.
    pub overdue: i64,
    /// The earliest due time among them.
    pub oldest_due: Option<Timestamp>,
    /// The rows in the quarantine.
    pub quarantined: i64,
}
