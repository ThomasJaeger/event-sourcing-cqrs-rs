//! The commerce service with its event store on SQL Server: the adapters a host runs it on, over
//! the two databases C#'s hosts on SQL Server use (ADR 0014).
//!
//! SQL Server holds what an append commits with and what a worker drains: the event store and its
//! outbox, the idempotency store and the delay queue. PostgreSQL holds what reads: the read models
//! and their checkpoints, with the workflow lock and the SKU registry beside them.

use event_store_sqlserver::{
    SqlServerDelayQueue, SqlServerEventStore, SqlServerIdempotencyStore, SqlServerPool,
};
use kernel::Clock;
use projection_postgres::PostgresWorkflowLock;
use sqlx::postgres::PgPool;

use crate::adapters::Adapters;
use crate::postgres::{AnotherStore, PostgresReadModels, PostgresSkuRegistry};

/// Every adapter on one SQL Server and one PostgreSQL database, over one clock.
#[derive(Clone, Debug)]
pub struct SqlServerAdapters<C> {
    pub store: SqlServerEventStore,
    pub clock: C,
    pub keys: SqlServerIdempotencyStore,
    pub lock: PostgresWorkflowLock,
    pub skus: PostgresSkuRegistry<AnotherStore<SqlServerEventStore>>,
    pub delays: SqlServerDelayQueue,
    pub read_models: PostgresReadModels,
}

impl<C: Clock> SqlServerAdapters<C> {
    /// The adapters over two migrated databases.
    pub fn new(sqlserver: SqlServerPool, postgres: PgPool, clock: C) -> Self {
        let store = SqlServerEventStore::new(sqlserver.clone());
        Self {
            skus: PostgresSkuRegistry::over(postgres.clone(), store.clone()),
            store,
            clock,
            keys: SqlServerIdempotencyStore::new(sqlserver.clone()),
            lock: PostgresWorkflowLock::new(postgres.clone()),
            delays: SqlServerDelayQueue::new(sqlserver),
            read_models: PostgresReadModels::new(postgres),
        }
    }
}

impl<C: Clock + 'static> Adapters for SqlServerAdapters<C> {
    type Store = SqlServerEventStore;
    type Clock = C;
    type Keys = SqlServerIdempotencyStore;
    type Lock = PostgresWorkflowLock;
    type Skus = PostgresSkuRegistry<AnotherStore<SqlServerEventStore>>;
    type Delays = SqlServerDelayQueue;
    type ReadModels = PostgresReadModels;

    fn store(&self) -> &SqlServerEventStore {
        &self.store
    }

    fn clock(&self) -> &C {
        &self.clock
    }

    fn keys(&self) -> &SqlServerIdempotencyStore {
        &self.keys
    }

    fn lock(&self) -> &PostgresWorkflowLock {
        &self.lock
    }

    fn skus(&self) -> &PostgresSkuRegistry<AnotherStore<SqlServerEventStore>> {
        &self.skus
    }

    fn delays(&self) -> &SqlServerDelayQueue {
        &self.delays
    }

    fn read_models(&self) -> &PostgresReadModels {
        &self.read_models
    }
}
