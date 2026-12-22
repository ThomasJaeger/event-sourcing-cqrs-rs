//! The KurrentDB adapter: the event store and the catch-up subscription that delivers its events
//! to the host's bus. Pattern from Chapter 8.
//!
//! The records are the C# reference's: a stream named by its stream id, the payload in the data
//! slot, and the schema version, the instant and the metadata in the metadata slot. A Rust host
//! and a C# host can run against one node, and each reads what the other wrote (ADR 0001). An
//! append writes no outbox row, because the server pushes what it commits to a subscription.
//!
//! KurrentDB holds events alone. The idempotency store, the delay queue and the subscription's
//! checkpoint live in the read models' PostgreSQL database, as C# keeps them (ADR 0015).

mod connection;
mod record;
mod settings;
mod store;
mod subscription;

pub use connection::{KurrentConnection, KurrentError};
pub use settings::{KurrentSettings, SettingsError};
pub use store::KurrentEventStore;
pub use subscription::{
    DISPATCH_CHECKPOINT, KurrentSubscription, SubscriptionError, dispatch_health,
};
