//! What the commerce service runs on.

use event_store_memory::{
    InMemoryDelayQueue, InMemoryEventStore, InMemoryIdempotencyStore, InMemoryWorkflowLock,
};
use kernel::{Clock, DelayQueue, DueCommands, EventStore, IdempotencyStore, WorkflowLock};

use crate::read_models::{InMemoryReadModels, ReadModels};
use crate::skus::{InMemorySkuRegistry, SkuRegistry};

/// One set of adapters for the commerce service: the event store, the companions C# keeps beside
/// it, and the read models. A host builds the PostgreSQL set; tests and demos build
/// [`InMemoryAdapters`].
pub trait Adapters: Send + Sync + 'static {
    type Store: EventStore;
    type Clock: Clock;
    type Keys: IdempotencyStore;
    type Lock: WorkflowLock;
    type Skus: SkuRegistry;
    type Delays: DelayQueue + DueCommands;
    type ReadModels: ReadModels;

    fn store(&self) -> &Self::Store;
    fn clock(&self) -> &Self::Clock;
    /// The claims and completions behind keyed commands.
    fn keys(&self) -> &Self::Keys;
    fn lock(&self) -> &Self::Lock;
    fn skus(&self) -> &Self::Skus;
    /// Where the workflows' timeouts wait until they fall due.
    fn delays(&self) -> &Self::Delays;
    fn read_models(&self) -> &Self::ReadModels;
}

/// Every adapter in memory, over one clock.
#[derive(Debug)]
pub struct InMemoryAdapters<C> {
    pub store: InMemoryEventStore,
    pub clock: C,
    pub keys: InMemoryIdempotencyStore,
    pub lock: InMemoryWorkflowLock,
    pub skus: InMemorySkuRegistry,
    pub delays: InMemoryDelayQueue,
    pub read_models: InMemoryReadModels,
}

impl<C: Clock> InMemoryAdapters<C> {
    pub fn new(clock: C) -> Self {
        Self {
            store: InMemoryEventStore::default(),
            clock,
            keys: InMemoryIdempotencyStore::default(),
            lock: InMemoryWorkflowLock::default(),
            skus: InMemorySkuRegistry::default(),
            delays: InMemoryDelayQueue::default(),
            read_models: InMemoryReadModels::default(),
        }
    }
}

impl<C: Clock + 'static> Adapters for InMemoryAdapters<C> {
    type Store = InMemoryEventStore;
    type Clock = C;
    type Keys = InMemoryIdempotencyStore;
    type Lock = InMemoryWorkflowLock;
    type Skus = InMemorySkuRegistry;
    type Delays = InMemoryDelayQueue;
    type ReadModels = InMemoryReadModels;

    fn store(&self) -> &InMemoryEventStore {
        &self.store
    }

    fn clock(&self) -> &C {
        &self.clock
    }

    fn keys(&self) -> &InMemoryIdempotencyStore {
        &self.keys
    }

    fn lock(&self) -> &InMemoryWorkflowLock {
        &self.lock
    }

    fn skus(&self) -> &InMemorySkuRegistry {
        &self.skus
    }

    fn delays(&self) -> &InMemoryDelayQueue {
        &self.delays
    }

    fn read_models(&self) -> &InMemoryReadModels {
        &self.read_models
    }
}
