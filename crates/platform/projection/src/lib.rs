//! The read side: projections that turn stored events into rows. Pattern from Chapter 13.
//!
//! A projection is a pure function from one handled event to one change (ADR 0007). Everything
//! around it belongs to the platform: a [`ProjectionStore`] writes the change and moves the
//! projection's checkpoint in one transaction, skipping an event at or below the checkpoint, and
//! [`deliver`] and [`catch_up`] feed the store from the log.
//!
//! Two stores implement the port. [`InMemoryProjectionStore`] holds a read model's [`Tables`] in
//! memory and runs its specification. The `projection-postgres` crate writes the shared schema.
//! The in-memory tables apply the same [`columns`] rules PostgreSQL applies, so one specification
//! holds for both.
//!
//! A write may publish a [`Notification`] to live readers. The store publishes it only if the
//! change commits, in the envelope and on the channel the C# web host listens on.

pub mod columns;
mod driver;
mod notification;
mod projection;
mod store;

pub use driver::{CatchUpError, CaughtUp, Delivered, DeliveryError, catch_up, deliver};
pub use notification::{CHANNEL, Notification};
pub use projection::{Delivery, ProjectedEvent, Projection, StoredEvent};
pub use store::{Applied, InMemoryProjectionStore, ProjectionStore, Row, Rows, StoreError, Tables};
