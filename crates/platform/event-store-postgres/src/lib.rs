//! The PostgreSQL adapter: the event store and the migration runner. Pattern from Chapter 8.
//!
//! The schema, the SQL and both advisory lock keys are the C# reference's, so a Rust host and a
//! C# host can run against one database: either migrates it, either appends to it, and each reads
//! what the other wrote (ADR 0001).

mod migrations;
mod store;

pub use migrations::{AppliedMigration, MIGRATION_LOCK_KEY, MigrationError, migrate};
pub use store::{APPEND_LOCK_KEY, PostgresEventStore};
