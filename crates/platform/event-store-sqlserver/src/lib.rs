//! The SQL Server adapter: the event store and its outbox relay, the idempotency store, the
//! delay queue and the migration runner. The outbox and the delay queue each read what is left
//! to do for `workers --status`. Pattern from Chapter 8.
//!
//! The schema, the T-SQL and every application lock resource are the C# reference's, so a Rust
//! host and a C# host can run against one database. Either migrates it and either appends to it.
//! Each reads what the other wrote, byte for byte (ADR 0001), recognizes a retry of a command the
//! other ran, and runs a command the other scheduled (ADR 0008). SQL Server has no LISTEN/NOTIFY,
//! so a host polls the outbox and the delay queue, as C#'s workers do (ADR 0014).

mod delay;
mod idempotency;
mod migrations;
mod outbox;
mod pool;
mod settings;
mod sql;
mod store;

pub use delay::{SqlServerDelayQueue, schedule_health};
pub use idempotency::SqlServerIdempotencyStore;
pub use migrations::{AppliedMigration, MIGRATION_LOCK_RESOURCE, MigrationError, migrate};
pub use outbox::{RELAY_LOCK_RESOURCE, RelayError, SqlServerOutboxRelay, dispatch_health};
pub use pool::{Client, PoolError, Session, SqlServerPool};
pub use settings::{SettingsError, SqlServerSettings};
pub use sql::SqlError;
pub use store::{APPEND_LOCK_RESOURCE, SqlServerEventStore};
