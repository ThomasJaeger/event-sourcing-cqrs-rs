//! Delivering stored events to a projection: one at a time, or from its checkpoint to the end of
//! the log. Pattern from Chapter 13.

use std::num::NonZeroU32;

use kernel::{CodecError, EventStore, ReadError};

use crate::projection::{ProjectedEvent, Projection, StoredEvent};
use crate::store::{Applied, ProjectionStore, StoreError};

/// What delivering one stored event did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Delivered {
    /// The projection does not handle the event. Nothing changed, the checkpoint included.
    Unhandled,
    /// The projection handled the event, and the store wrote its change or found it at or below
    /// the checkpoint.
    Handled(Applied),
}

/// A delivery that failed. Nothing it would have written is kept, so delivering the same event
/// again is safe.
#[derive(Debug, thiserror::Error)]
pub enum DeliveryError {
    #[error("projection {projection} cannot read the {event_type} at position {position}")]
    Unreadable {
        projection: &'static str,
        position: i64,
        event_type: String,
        #[source]
        source: CodecError,
    },
    #[error("projection {projection} could not apply the event at position {position}")]
    Store {
        projection: &'static str,
        position: i64,
        #[source]
        source: StoreError,
    },
}

/// Delivers one stored event to a projection. An event it does not handle passes by without a
/// write; one it handles is projected to its change, which the store applies under the
/// checkpoint rule.
pub async fn deliver<P: Projection, S: ProjectionStore<P>>(
    store: &S,
    event: StoredEvent<'_>,
) -> Result<Delivered, DeliveryError> {
    if !P::Event::EVENT_TYPES.contains(&event.event_type) {
        return Ok(Delivered::Unhandled);
    }
    let position = event.delivery.global_position;
    let handled = P::Event::from_event(event.event_type, event.event_version, event.payload)
        .map_err(|source| DeliveryError::Unreadable {
            projection: P::NAME,
            position,
            event_type: event.event_type.to_owned(),
            source,
        })?;
    let change = P::project(handled, &event.delivery);
    let applied = store
        .apply(&event.delivery, &change)
        .await
        .map_err(|source| DeliveryError::Store {
            projection: P::NAME,
            position,
            source,
        })?;
    Ok(Delivered::Handled(applied))
}

/// How far a catch-up got.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CaughtUp {
    /// The position of the last event read, or the checkpoint it started from when the log held
    /// nothing after it. Unhandled events count as read even though the checkpoint stays put.
    pub position: i64,
    /// How many changes the store wrote.
    pub written: u64,
}

#[derive(Debug, thiserror::Error)]
pub enum CatchUpError {
    #[error("projection {projection} could not read its checkpoint")]
    Checkpoint {
        projection: &'static str,
        #[source]
        source: StoreError,
    },
    #[error("projection {projection} could not read the log after position {after}")]
    Read {
        projection: &'static str,
        after: i64,
        #[source]
        source: ReadError,
    },
    #[error(transparent)]
    Delivery(#[from] DeliveryError),
}

/// Brings a projection up to the end of the log: reads `read_all` from its checkpoint in
/// batches and delivers each event, until a read comes back empty.
///
/// Every event is applied in its own transaction, so dropping the future between two events
/// loses nothing, and the next catch-up resumes from the checkpoint. A host runs this before it
/// starts delivering from the outbox, as C# does at startup, so the live lane never overtakes it.
pub async fn catch_up<P, S, E>(
    store: &S,
    events: &E,
    batch_size: NonZeroU32,
) -> Result<CaughtUp, CatchUpError>
where
    P: Projection,
    S: ProjectionStore<P>,
    E: EventStore,
{
    let checkpoint = store
        .checkpoint()
        .await
        .map_err(|source| CatchUpError::Checkpoint {
            projection: P::NAME,
            source,
        })?;
    let mut caught_up = CaughtUp {
        position: checkpoint.unwrap_or(0),
        written: 0,
    };
    loop {
        let batch = events
            .read_all(caught_up.position, batch_size.get())
            .await
            .map_err(|source| CatchUpError::Read {
                projection: P::NAME,
                after: caught_up.position,
                source,
            })?;
        if batch.is_empty() {
            return Ok(caught_up);
        }
        for event in &batch {
            if let Delivered::Handled(Applied::Written { .. }) =
                deliver::<P, S>(store, StoredEvent::from(event)).await?
            {
                caught_up.written += 1;
            }
            caught_up.position = event.global_position;
        }
    }
}
