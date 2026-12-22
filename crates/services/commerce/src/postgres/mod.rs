//! The commerce service on PostgreSQL: the adapters a host runs it on, all over one database.
//!
//! The event store and its outbox, the idempotency store, the workflow lock, the SKU registry,
//! the delay queue and the read models share one pool, as the Rust edition keeps them in one
//! database. The outbox relay and the wakeups that drive it live beside the event store in
//! `event-store-postgres`; a host runs them against [`crate::Commerce`] as its bus (ADR 0008).

mod read_models;
mod skus;

use event_store_postgres::{PostgresDelayQueue, PostgresEventStore, PostgresIdempotencyStore};
use kernel::Clock;
use projection_postgres::PostgresWorkflowLock;
use sqlx::postgres::PgPool;

use crate::adapters::Adapters;

pub use read_models::PostgresReadModels;
pub use skus::{AnotherStore, ConflictingHistory, HistoricLog, PostgresSkuRegistry, SameDatabase};

/// Every adapter on one PostgreSQL database, over one clock.
#[derive(Clone, Debug)]
pub struct PostgresAdapters<C> {
    pub store: PostgresEventStore,
    pub clock: C,
    pub keys: PostgresIdempotencyStore,
    pub lock: PostgresWorkflowLock,
    pub skus: PostgresSkuRegistry,
    pub delays: PostgresDelayQueue,
    pub read_models: PostgresReadModels,
}

impl<C: Clock> PostgresAdapters<C> {
    /// The adapters over a migrated database.
    pub fn new(pool: PgPool, clock: C) -> Self {
        Self {
            store: PostgresEventStore::new(pool.clone()),
            clock,
            skus: PostgresSkuRegistry::new(pool.clone()),
            keys: PostgresIdempotencyStore::new(pool.clone()),
            lock: PostgresWorkflowLock::new(pool.clone()),
            delays: PostgresDelayQueue::new(pool.clone()),
            read_models: PostgresReadModels::new(pool),
        }
    }
}

impl<C: Clock + 'static> Adapters for PostgresAdapters<C> {
    type Store = PostgresEventStore;
    type Clock = C;
    type Keys = PostgresIdempotencyStore;
    type Lock = PostgresWorkflowLock;
    type Skus = PostgresSkuRegistry;
    type Delays = PostgresDelayQueue;
    type ReadModels = PostgresReadModels;

    fn store(&self) -> &PostgresEventStore {
        &self.store
    }

    fn clock(&self) -> &C {
        &self.clock
    }

    fn keys(&self) -> &PostgresIdempotencyStore {
        &self.keys
    }

    fn lock(&self) -> &PostgresWorkflowLock {
        &self.lock
    }

    fn skus(&self) -> &PostgresSkuRegistry {
        &self.skus
    }

    fn delays(&self) -> &PostgresDelayQueue {
        &self.delays
    }

    fn read_models(&self) -> &PostgresReadModels {
        &self.read_models
    }
}
