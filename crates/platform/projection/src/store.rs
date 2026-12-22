//! Where a projection's changes land, and the checkpoint rule every store keeps (ADR 0007).

use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::marker::PhantomData;
use std::sync::Mutex;

use kernel::{BoxError, TenantId};
use serde_json::{Map, Value};

use crate::columns::ColumnError;
use crate::notification::Notification;
use crate::projection::{Delivery, Projection};

/// One row: column name to the text a reader of the column sees (`projection::columns`).
pub type Row = Map<String, Value>;

/// Every row of a read model, table by table, each table's rows in key order.
pub type Rows = BTreeMap<String, Vec<Row>>;

/// What a store did with one delivery.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Applied {
    /// The change was written and the checkpoint moved to the delivery's position. The
    /// notification, if the write made one, was published with the commit.
    Written { notification: Option<Notification> },
    /// The delivery was at or below the checkpoint: an event the read model already holds,
    /// redelivered or arriving late. Nothing changed.
    AtOrBelowCheckpoint,
}

/// The store failed: its database, its connection, or a value a statement cannot write. A failed
/// delivery leaves nothing behind, neither its change nor a moved checkpoint.
#[derive(Debug, thiserror::Error)]
#[error(transparent)]
pub struct StoreError(#[from] BoxError);

/// A read model's tables and its checkpoint, written together.
pub trait ProjectionStore<P: Projection>: Send + Sync {
    /// Applies one change under the checkpoint rule, in one transaction: lock the checkpoint,
    /// skip a delivery at or below it, write the change, publish the notification the write
    /// made, and move the checkpoint to the delivery's position.
    fn apply(
        &self,
        delivery: &Delivery,
        change: &P::Change,
    ) -> impl Future<Output = Result<Applied, StoreError>> + Send;

    /// The stored checkpoint: the position of the last event applied, or `None` before the first.
    fn checkpoint(&self) -> impl Future<Output = Result<Option<i64>, StoreError>> + Send;

    /// Every row of the read model, for its specification and for an operator reading it whole.
    fn rows(&self) -> impl Future<Output = Result<Rows, StoreError>> + Send;
}

/// A read model's tables held in memory.
///
/// `write` applies a change exactly as the read model's SQL does: the same keys, the same
/// conflict rule, and every stored value through the column rule its SQL type applies. It
/// changes nothing when it fails, as a rolled-back statement changes nothing. It returns the
/// notification the SQL would publish, decided on the same rows.
pub trait Tables: Default + Send + 'static {
    type Change;

    fn write(
        &mut self,
        tenant: TenantId,
        change: &Self::Change,
    ) -> Result<Option<Notification>, ColumnError>;

    /// Every row, as the read model's SQL would read it back: every table, an empty one
    /// included, each in key order.
    fn rows(&self) -> Rows;
}

/// A [`ProjectionStore`] over [`Tables`] in memory, for specifications and tests.
pub struct InMemoryProjectionStore<P, T> {
    state: Mutex<State<T>>,
    projection: PhantomData<fn() -> P>,
}

struct State<T> {
    checkpoint: Option<i64>,
    tables: T,
}

#[derive(Debug, thiserror::Error)]
#[error("the in-memory store is unusable: a thread panicked while writing it")]
struct Poisoned;

impl<P: Projection, T: Tables<Change = P::Change>> InMemoryProjectionStore<P, T> {
    pub fn new() -> Self {
        Self {
            state: Mutex::new(State {
                checkpoint: None,
                tables: T::default(),
            }),
            projection: PhantomData,
        }
    }

    /// Reads the tables as they stand, as a workflow's lookup reads a read model's table.
    pub fn read<R>(&self, read: impl FnOnce(&T) -> R) -> Result<R, StoreError> {
        self.with_state(|state| read(&state.tables))
    }

    fn with_state<R>(&self, work: impl FnOnce(&mut State<T>) -> R) -> Result<R, StoreError> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| StoreError(Box::new(Poisoned)))?;
        Ok(work(&mut state))
    }
}

impl<P: Projection, T: Tables<Change = P::Change>> Default for InMemoryProjectionStore<P, T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<P, T> fmt::Debug for InMemoryProjectionStore<P, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InMemoryProjectionStore")
            .finish_non_exhaustive()
    }
}

impl<P: Projection, T: Tables<Change = P::Change>> ProjectionStore<P>
    for InMemoryProjectionStore<P, T>
{
    async fn apply(&self, delivery: &Delivery, change: &P::Change) -> Result<Applied, StoreError> {
        self.with_state(|state| {
            if delivery.global_position <= state.checkpoint.unwrap_or(0) {
                return Ok(Applied::AtOrBelowCheckpoint);
            }
            let notification = state
                .tables
                .write(delivery.tenant, change)
                .map_err(|error| StoreError(Box::new(error)))?;
            state.checkpoint = Some(delivery.global_position);
            Ok(Applied::Written { notification })
        })?
    }

    async fn checkpoint(&self) -> Result<Option<i64>, StoreError> {
        self.with_state(|state| state.checkpoint)
    }

    async fn rows(&self) -> Result<Rows, StoreError> {
        self.with_state(|state| state.tables.rows())
    }
}
