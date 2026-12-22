//! The PostgreSQL adapter: the event store and its outbox relay, the idempotency store, the
//! delay queue, the wakeups that drive the relay and the queue, and the migration runner. The
//! outbox and the delay queue each read what is left to do for `workers --status`. Pattern from
//! Chapter 8.
//!
//! The schema, the SQL and both advisory lock keys are the C# reference's, so a Rust host and a
//! C# host can run against one database. Either migrates it and either appends to it. Each reads
//! what the other wrote (ADR 0001), recognizes a retry of a command the other ran, and runs a
//! command the other scheduled (ADR 0008). [`Timestamptz`] carries an instant in and out of any
//! of the schema's `TIMESTAMPTZ` columns the way Npgsql does, infinities included.

mod delay;
mod idempotency;
mod migrations;
mod outbox;
mod store;
mod timestamptz;
mod wakeups;

pub use delay::{PostgresDelayQueue, schedule_health};
pub use idempotency::PostgresIdempotencyStore;
pub use migrations::{AppliedMigration, MIGRATION_LOCK_KEY, MigrationError, migrate};
pub use outbox::{PostgresOutboxRelay, RELAY_LOCK_KEY, RelayError, dispatch_health};
pub use store::{APPEND_LOCK_KEY, PostgresEventStore};
pub use timestamptz::Timestamptz;
pub use wakeups::{DELAY_QUEUE_CHANNEL, OUTBOX_CHANNEL, Wakeups};
