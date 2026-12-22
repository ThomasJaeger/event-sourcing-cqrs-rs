//! The DynamoDB adapter: the event store, the table it keeps, and the dispatch the table's change
//! stream wakes. Pattern from Chapter 8.
//!
//! The table is the C# reference's (ADR 0001): one row per event under its stream, a second under
//! one log partition whose sort key is the global position, a row that keeps each event id from
//! being used twice, and one counter every append moves on in the same transaction. A Rust host
//! and a C# host can run against one table, and each reads what the other wrote. An append writes
//! no outbox row, because the table's stream says when there is something to read.
//!
//! The table holds events alone. The idempotency store, the delay queue and the dispatch's
//! checkpoint live in the read models' PostgreSQL database, as C# keeps them (ADR 0016).

mod cancellation;
mod connection;
mod dispatch;
mod health;
mod provision;
mod record;
mod schema;
mod settings;
mod store;

pub use connection::{DynamoDbConnection, DynamoDbError, REGION};
pub use dispatch::{DISPATCH_CHECKPOINT, DynamoDbDispatch, DynamoDbDispatchError};
pub use health::dispatch_health;
pub use provision::provision;
pub use settings::{DEFAULT_TABLE, DynamoDbSettings, SettingsError};
pub use store::DynamoDbEventStore;
