//! The commerce service with its events in a store that holds nothing else, and everything else in
//! PostgreSQL: the split C#'s hosts make on KurrentDB (ADR 0015).
//!
//! PostgreSQL holds the idempotency store and the delay queue beside the read models, their
//! checkpoints, the workflow lock and the SKU registry. None of them commits with an append
//! anywhere, so moving the events out changes no rule.

use event_store_postgres::{PostgresDelayQueue, PostgresIdempotencyStore};
use kernel::{Clock, EventStore};
use projection_postgres::PostgresWorkflowLock;
use sqlx::postgres::PgPool;

use crate::adapters::Adapters;
use crate::postgres::{AnotherStore, PostgresReadModels, PostgresSkuRegistry};

/// Every adapter but the event store on one PostgreSQL database, over one clock.
#[derive(Clone, Debug)]
pub struct SeparateLogAdapters<S, C> {
    pub store: S,
    pub clock: C,
    pub keys: PostgresIdempotencyStore,
    pub lock: PostgresWorkflowLock,
    pub skus: PostgresSkuRegistry<AnotherStore<S>>,
    pub delays: PostgresDelayQueue,
    pub read_models: PostgresReadModels,
}

impl<S: EventStore + Clone, C: Clock> SeparateLogAdapters<S, C> {
    /// The adapters over `store` and a migrated PostgreSQL database.
    pub fn new(store: S, postgres: PgPool, clock: C) -> Self {
        Self {
            skus: PostgresSkuRegistry::over(postgres.clone(), store.clone()),
            store,
            clock,
            keys: PostgresIdempotencyStore::new(postgres.clone()),
            lock: PostgresWorkflowLock::new(postgres.clone()),
            delays: PostgresDelayQueue::new(postgres.clone()),
            read_models: PostgresReadModels::new(postgres),
        }
    }
}

impl<S: EventStore + 'static, C: Clock + 'static> Adapters for SeparateLogAdapters<S, C> {
    type Store = S;
    type Clock = C;
    type Keys = PostgresIdempotencyStore;
    type Lock = PostgresWorkflowLock;
    type Skus = PostgresSkuRegistry<AnotherStore<S>>;
    type Delays = PostgresDelayQueue;
    type ReadModels = PostgresReadModels;

    fn store(&self) -> &S {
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

    fn skus(&self) -> &PostgresSkuRegistry<AnotherStore<S>> {
        &self.skus
    }

    fn delays(&self) -> &PostgresDelayQueue {
        &self.delays
    }

    fn read_models(&self) -> &PostgresReadModels {
        &self.read_models
    }
}
