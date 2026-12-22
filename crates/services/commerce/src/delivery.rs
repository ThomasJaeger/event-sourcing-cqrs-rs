//! Delivering what the event store relays, and running what the delay queue hands back (ADR 0008).
//! Pattern from Chapters 10 and 13.
//!
//! A stored event goes to every read model first and then to the workflow that answers it, as
//! C#'s in-process dispatcher delivers an outbox message. Order fulfillment answers under the
//! order's lock, as every C# step of an order's workflow runs; the return workflow takes none,
//! because nothing it sends names an order's workflow. A due timeout runs as C# runs it through
//! its command pipeline: its key claimed, the order's lock held, the completion recorded.

use std::num::NonZeroU32;

use application::{AuthorizationMode, fingerprint};
use current_roles::CurrentRolesProjection;
use customer_summary::CustomerSummaryProjection;
use fulfillment::Shipment;
use inventory_dashboard::InventoryDashboardProjection;
use kernel::codec::encode_command;
use kernel::{
    Aggregate, BoxError, Clock, CommandKey, DueCommand, EventBus, IdempotencyStore, RelayedEvent,
    RunDue, ScheduledCommand, StreamId, TenantId, WorkflowLock,
};
use order_detail::OrderDetailProjection;
use order_fulfillment::{OrderFulfillment, OrderFulfillmentMessage};
use order_id_to_payment_id::OrderIdToPaymentIdProjection;
use order_list::OrderListProjection;
use order_throughput::OrderThroughputProjection;
use process_manager::{Cause, Message, ProcessManager, Timeout};
use projection::{CatchUpError, CaughtUp, Projection, StoredEvent};
use returns::{ReturnMessage, ReturnWorkflow};
use sku_to_inventory_id::SkuToInventoryIdProjection;
use uuid::Uuid;

use crate::adapters::Adapters;
use crate::dispatch::Commerce;
use crate::order_lock::OrderLock;
use crate::port::ServicePort;
use crate::read_models::ReadModels;

/// How many events one read of the log takes while a read model catches up.
const CATCH_UP_BATCH: NonZeroU32 = NonZeroU32::MIN.saturating_add(499);

/// Why a stored event was not delivered. Delivering it again is safe: a read model skips what
/// its checkpoint already holds, and a workflow resumes from what its stream saved.
#[derive(Debug, thiserror::Error)]
pub enum DeliveryError {
    /// A read model could not apply the event. Nothing it would have written is kept.
    #[error(transparent)]
    ReadModel(#[from] projection::DeliveryError),
    /// A workflow could not answer the event. What it saved and sent before the failure stays.
    #[error("workflow {workflow} could not answer the {event_type} at position {position}")]
    Workflow {
        workflow: &'static str,
        event_type: String,
        position: i64,
        #[source]
        source: BoxError,
    },
}

/// A shipment event's shipment, or a timeout's order, that the store does not hold. The text is
/// C#'s `AggregateNotFoundException`.
#[derive(Debug, thiserror::Error)]
#[error("Aggregate {0} was not found.")]
struct NotFound(Uuid);

/// A due command the order fulfillment workflow does not schedule.
#[derive(Debug, thiserror::Error)]
#[error("a due {0} is not a timeout the order fulfillment workflow schedules")]
struct NotATimeout(&'static str);

/// A due timeout whose key is bound to another request: C#'s `IdempotencyConflictException`,
/// which leaves the timeout to fail until the queue gives up on it.
#[derive(Debug, thiserror::Error)]
#[error("the key {key} of a due {command_type} is bound to another request")]
struct KeyBoundElsewhere {
    key: CommandKey,
    command_type: String,
}

/// The commerce service is the in-process bus a host's outbox relay publishes to.
impl<A: Adapters> EventBus for Commerce<A> {
    async fn publish(&self, event: &RelayedEvent) -> Result<(), BoxError> {
        Ok(self.deliver(event).await?)
    }
}

impl<A: Adapters> Commerce<A> {
    /// Brings every read model to the end of the log from its own checkpoint, as C#'s
    /// `ProjectionStartupCatchUpService` does before its outbox processor starts. A host runs it
    /// before it relays, so a read model rebuilt from nothing, or one a relay never reached, is
    /// whole before live events arrive. Answers how far each one got.
    pub async fn catch_up_read_models(
        &self,
    ) -> Result<[(&'static str, CaughtUp); 8], CatchUpError> {
        let store = self.adapters().store();
        let read_models = self.adapters().read_models();
        Ok([
            (
                OrderListProjection::NAME,
                projection::catch_up::<OrderListProjection, _, _>(
                    read_models.order_list(),
                    store,
                    CATCH_UP_BATCH,
                )
                .await?,
            ),
            (
                SkuToInventoryIdProjection::NAME,
                projection::catch_up::<SkuToInventoryIdProjection, _, _>(
                    read_models.sku_lookup(),
                    store,
                    CATCH_UP_BATCH,
                )
                .await?,
            ),
            (
                OrderIdToPaymentIdProjection::NAME,
                projection::catch_up::<OrderIdToPaymentIdProjection, _, _>(
                    read_models.payment_lookup(),
                    store,
                    CATCH_UP_BATCH,
                )
                .await?,
            ),
            (
                CurrentRolesProjection::NAME,
                projection::catch_up::<CurrentRolesProjection, _, _>(
                    read_models.current_roles(),
                    store,
                    CATCH_UP_BATCH,
                )
                .await?,
            ),
            (
                InventoryDashboardProjection::NAME,
                projection::catch_up::<InventoryDashboardProjection, _, _>(
                    read_models.inventory_dashboard(),
                    store,
                    CATCH_UP_BATCH,
                )
                .await?,
            ),
            (
                CustomerSummaryProjection::NAME,
                projection::catch_up::<CustomerSummaryProjection, _, _>(
                    read_models.customer_summary(),
                    store,
                    CATCH_UP_BATCH,
                )
                .await?,
            ),
            (
                OrderThroughputProjection::NAME,
                projection::catch_up::<OrderThroughputProjection, _, _>(
                    read_models.order_throughput(),
                    store,
                    CATCH_UP_BATCH,
                )
                .await?,
            ),
            (
                OrderDetailProjection::NAME,
                projection::catch_up::<OrderDetailProjection, _, _>(
                    read_models.order_detail(),
                    store,
                    CATCH_UP_BATCH,
                )
                .await?,
            ),
        ])
    }

    /// Delivers one stored event: to every read model, then to the workflow that answers it.
    /// An error asks for the event again, as a C# handler's exception fails the outbox message.
    pub async fn deliver(&self, event: &RelayedEvent) -> Result<(), DeliveryError> {
        let stored = StoredEvent::from(event);
        let read_models = self.adapters().read_models();
        projection::deliver::<OrderListProjection, _>(read_models.order_list(), stored).await?;
        projection::deliver::<SkuToInventoryIdProjection, _>(read_models.sku_lookup(), stored)
            .await?;
        projection::deliver::<OrderIdToPaymentIdProjection, _>(
            read_models.payment_lookup(),
            stored,
        )
        .await?;
        projection::deliver::<CurrentRolesProjection, _>(read_models.current_roles(), stored)
            .await?;
        projection::deliver::<InventoryDashboardProjection, _>(
            read_models.inventory_dashboard(),
            stored,
        )
        .await?;
        projection::deliver::<CustomerSummaryProjection, _>(read_models.customer_summary(), stored)
            .await?;
        projection::deliver::<OrderThroughputProjection, _>(read_models.order_throughput(), stored)
            .await?;
        projection::deliver::<OrderDetailProjection, _>(read_models.order_detail(), stored).await?;

        let cause = Cause {
            event_id: event.metadata.event_id,
            correlation_id: event.metadata.correlation_id,
            tenant: event.metadata.tenant,
            occurred_utc: event.metadata.occurred_utc,
        };
        let failed = |workflow: &'static str| {
            move |source: BoxError| DeliveryError::Workflow {
                workflow,
                event_type: event.event_type.clone(),
                position: event.global_position,
                source,
            }
        };
        if OrderFulfillmentMessage::EVENT_TYPES.contains(&event.event_type.as_str()) {
            self.fulfil(event, &cause)
                .await
                .map_err(failed(OrderFulfillment::NAME))?;
        }
        if ReturnMessage::EVENT_TYPES.contains(&event.event_type.as_str()) {
            self.process_return(event, &cause)
                .await
                .map_err(failed(ReturnWorkflow::NAME))?;
        }
        Ok(())
    }

    async fn fulfil(&self, event: &RelayedEvent, cause: &Cause) -> Result<(), BoxError> {
        let message = OrderFulfillmentMessage::from_event(
            &event.event_type,
            event.event_version,
            &event.payload,
        )?;
        let order_id = self.order_answered_by(&message, cause.tenant).await?;
        self.fulfil_within_order(&message, cause, order_id).await
    }

    async fn process_return(&self, event: &RelayedEvent, cause: &Cause) -> Result<(), BoxError> {
        let message =
            ReturnMessage::from_event(&event.event_type, event.event_version, &event.payload)?;
        let mut port = ServicePort::new(self, cause, ReturnWorkflow::ACTOR, None);
        ReturnWorkflow::react(&message, cause, &mut port).await?;
        Ok(())
    }

    /// The order a message to order fulfillment belongs to. A shipment's event names only the
    /// shipment, so its order is read from the shipment, as C# loads it.
    async fn order_answered_by(
        &self,
        message: &OrderFulfillmentMessage,
        tenant: TenantId,
    ) -> Result<Uuid, BoxError> {
        let shipment_id = match message {
            OrderFulfillmentMessage::OrderPlaced(placed) => return Ok(placed.order_id),
            OrderFulfillmentMessage::OrderCancelled(cancelled) => return Ok(cancelled.order_id),
            OrderFulfillmentMessage::PaymentAuthorized(authorized) => {
                return Ok(authorized.order_id);
            }
            OrderFulfillmentMessage::TimeoutAwaitingPaymentForOrder(timeout) => {
                return Ok(timeout.order_id);
            }
            OrderFulfillmentMessage::TimeoutAwaitingDispatchForOrder(timeout) => {
                return Ok(timeout.order_id);
            }
            OrderFulfillmentMessage::ShipmentDispatched(dispatched) => dispatched.shipment_id,
            OrderFulfillmentMessage::ShipmentDelivered(delivered) => delivered.shipment_id,
        };
        let stream = StreamId::new(Shipment::STREAM_PREFIX, tenant, shipment_id);
        let (shipment, _) = self.handler().load::<Shipment>(&stream).await?;
        shipment
            .order_id()
            .ok_or_else(|| Box::new(NotFound(shipment_id)) as BoxError)
    }

    /// Runs an order fulfillment reaction under the order's lock. A command the reaction sends for
    /// the same order runs inside the lock rather than wait for it.
    async fn fulfil_within_order(
        &self,
        message: &OrderFulfillmentMessage,
        cause: &Cause,
        order_id: Uuid,
    ) -> Result<(), BoxError> {
        let order = OrderLock::new(cause.tenant, order_id);
        let locks = self.adapters().lock();
        let held = locks.hold(order.key()).await?;
        let mut port = ServicePort::new(self, cause, OrderFulfillment::ACTOR, Some(order));
        let reacted = OrderFulfillment::react(message, cause, &mut port).await;
        let released = locks.release(held).await;
        reacted?;
        released?;
        Ok(())
    }
}

/// A timeout as the delay queue stored it, read back, with what its key's claim is made from.
struct DueTimeout {
    message: OrderFulfillmentMessage,
    order_id: Uuid,
    /// The .NET type name C# fingerprints the timeout under.
    type_name: String,
    /// The timeout written again in the stored form its codec writes, which the fingerprint
    /// reads; the queue may hand back a normalized copy of what it was given.
    stored: String,
}

impl DueTimeout {
    fn read(scheduled: &ScheduledCommand) -> Result<Self, BoxError> {
        let message =
            OrderFulfillmentMessage::from_timeout(&scheduled.command_type, &scheduled.payload)?;
        let (order_id, type_name, stored) = match &message {
            OrderFulfillmentMessage::TimeoutAwaitingPaymentForOrder(timeout) => {
                (timeout.order_id, type_name(timeout), stored(timeout)?)
            }
            OrderFulfillmentMessage::TimeoutAwaitingDispatchForOrder(timeout) => {
                (timeout.order_id, type_name(timeout), stored(timeout)?)
            }
            other => return Err(Box::new(NotATimeout(other.message_type()))),
        };
        Ok(Self {
            message,
            order_id,
            type_name,
            stored,
        })
    }
}

fn type_name<T: Timeout>(_: &T) -> String {
    format!("{}.{}", T::TYPE_NAMESPACE, T::COMMAND_TYPE)
}

fn stored<T: Timeout>(timeout: &T) -> Result<String, BoxError> {
    Ok(encode_command(T::COMMAND_TYPE, timeout)?)
}

/// Runs a workflow's timeout as C# runs one through its command pipeline: the key claimed for
/// the timeout's fingerprint under the system actor that scheduled it, nothing done again for a
/// completed key, the reaction run under the order's lock, and the completion recorded. The
/// reaction names the event that scheduled the timeout as its cause.
impl<A: Adapters> RunDue for Commerce<A> {
    async fn run(&self, due: &DueCommand) -> Result<(), BoxError> {
        let scheduled = &due.command;
        let timeout = DueTimeout::read(scheduled)?;
        let fingerprint = fingerprint(
            scheduled.actor_id,
            AuthorizationMode::SystemActor,
            &timeout.type_name,
            &timeout.stored,
        )?;
        let keys = self.adapters().keys();
        let claim = keys
            .claim(scheduled.tenant, &scheduled.idempotency_key, &fingerprint)
            .await?;
        if claim.fingerprint.as_deref() != Some(fingerprint.as_str()) {
            return Err(Box::new(KeyBoundElsewhere {
                key: scheduled.idempotency_key.clone(),
                command_type: scheduled.command_type.clone(),
            }));
        }
        if claim.completed {
            return Ok(());
        }
        let cause = Cause {
            event_id: scheduled.causation_id,
            correlation_id: scheduled.correlation_id,
            tenant: scheduled.tenant,
            occurred_utc: self.adapters().clock().now(),
        };
        self.fulfil_within_order(&timeout.message, &cause, timeout.order_id)
            .await?;
        keys.record_completion(
            scheduled.tenant,
            &scheduled.idempotency_key,
            &scheduled.command_type,
        )
        .await?;
        Ok(())
    }
}
