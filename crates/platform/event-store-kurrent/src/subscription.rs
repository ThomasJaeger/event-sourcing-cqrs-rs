//! The catch-up subscription that delivers the log to the host's bus, and what `workers --status`
//! reads of it: C#'s `KurrentSubscriptionService` and `KurrentDispatchHealthReader`.

use std::convert::Infallible;

use kernel::{
    BoxError, DispatchCheckpoint, DispatchHealth, EventBus, ReadError, RelayedEvent, Timestamp,
};
use kurrentdb::{ResolvedEvent, SubscribeToAllOptions, SubscriptionEvent};

use crate::connection::{KurrentConnection, KurrentError};
use crate::record::{follows, global_position, recorded};
use crate::store::{aggregate_streams, log_position, open_log};

/// The name C# keeps the subscription's checkpoint under, beside the projections' own.
pub const DISPATCH_CHECKPOINT: &str = "kurrent-subscription-dispatch";

/// Why a subscription ended.
#[derive(Debug, thiserror::Error)]
pub enum SubscriptionError {
    #[error("the subscription's checkpoint could not be read")]
    ReadCheckpoint(#[source] BoxError),
    #[error("the subscription ended")]
    Subscription(#[source] KurrentError),
    #[error("an event in the log does not read")]
    Read(#[from] ReadError),
    #[error("the event at position {position} was refused")]
    Refused {
        position: i64,
        #[source]
        source: BoxError,
    },
    #[error("position {position} could not be recorded")]
    Checkpoint {
        position: i64,
        #[source]
        source: BoxError,
    },
}

/// Delivers every aggregate event to a bus in log order, from where its checkpoint stands.
#[derive(Clone, Debug)]
pub struct KurrentSubscription<C> {
    connection: KurrentConnection,
    checkpoint: C,
}

impl<C: DispatchCheckpoint> KurrentSubscription<C> {
    pub fn new(connection: KurrentConnection, checkpoint: C) -> Self {
        Self {
            connection,
            checkpoint,
        }
    }

    /// Follows the log until something fails. The caller waits a little and runs it again, and it
    /// goes on after the checkpoint: an event delivered but not recorded is delivered again, and
    /// one the bus refuses holds back every later one.
    pub async fn run(&self, bus: &impl EventBus) -> Result<Infallible, SubscriptionError> {
        let mut position = self
            .checkpoint
            .position()
            .await
            .map_err(SubscriptionError::ReadCheckpoint)?;
        let lease = self
            .connection
            .lease()
            .map_err(SubscriptionError::Subscription)?;
        let mut options = SubscribeToAllOptions::default()
            .position(log_position(position))
            .filter(aggregate_streams());
        if let Some(credentials) = self.connection.credentials() {
            options = options.authenticated(credentials);
        }
        // A subscription starts after its position, where a read starts on it.
        let mut subscription = Box::pin(lease.client.subscribe_to_all(&options)).await;
        loop {
            let message = subscription
                .next_subscription_event()
                .await
                .map_err(|error| {
                    SubscriptionError::Subscription(self.connection.failed(&lease, error))
                })?;
            match message {
                SubscriptionEvent::EventAppeared(event) => {
                    position = self.deliver(&event, position, bus).await?;
                }
                // The server says how far it has looked when the filter drops a long stretch, so
                // the next subscription does not look through it again.
                SubscriptionEvent::Checkpoint(reached) => {
                    let reached = i64::try_from(reached.commit).map_err(|_| {
                        SubscriptionError::Subscription(KurrentError::PositionOutOfRange(
                            reached.commit,
                        ))
                    })?;
                    self.checkpoint.passed(reached).await.map_err(|source| {
                        SubscriptionError::Checkpoint {
                            position: reached,
                            source,
                        }
                    })?;
                }
                _ => {}
            }
        }
    }

    /// Offers one event to the bus and records its position, which it answers.
    async fn deliver(
        &self,
        event: &ResolvedEvent,
        previous: i64,
        bus: &impl EventBus,
    ) -> Result<i64, SubscriptionError> {
        let position = global_position(event).map_err(SubscriptionError::Subscription)?;
        follows(Some(previous), position).map_err(SubscriptionError::Subscription)?;
        bus.publish(&RelayedEvent::from(recorded(event)?))
            .await
            .map_err(|source| SubscriptionError::Refused { position, source })?;
        self.checkpoint
            .delivered(position)
            .await
            .map_err(|source| SubscriptionError::Checkpoint { position, source })?;
        Ok(position)
    }
}

/// Reads what the subscription has left to deliver after `position`, its checkpoint, as C#'s
/// reader does: the first event past it, waiting since the server recorded it. `last_success` is
/// the checkpoint's own. A subscription keeps no quarantine and counts no attempts.
pub async fn dispatch_health(
    connection: &KurrentConnection,
    position: i64,
    last_success: Option<Timestamp>,
) -> Result<DispatchHealth, KurrentError> {
    let mut health = DispatchHealth {
        source: "KurrentDB subscription",
        pending_position: None,
        pending_since: None,
        last_success,
        quarantined: None,
        attempts: None,
        retry_at: None,
        incomplete: false,
    };
    let lease = connection.lease()?;
    let failed = |error| connection.failed(&lease, error);
    // The event on the checkpoint, when there is one, and the first after it.
    let mut read = open_log(connection, &lease.client, position, 2)
        .await
        .map_err(failed)?;
    while let Some(event) = read.next().await.map_err(failed)? {
        let pending = global_position(&event)?;
        if pending > position {
            health.pending_position = Some(pending);
            health.pending_since =
                Some(Timestamp::from_datetime(event.get_original_event().created));
            break;
        }
    }
    Ok(health)
}
