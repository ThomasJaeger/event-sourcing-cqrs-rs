//! The rules C# keeps above the commerce aggregates, at the points its pipeline and handlers run
//! them (ADR 0008).
//!
//! - Every command that names an order runs under the order's lock: the order's own commands,
//!   authorizing its payment, and scheduling or dispatching its shipment (C#'s
//!   `IOrderWorkflowCommand` and `WorkflowCommandBehavior`).
//! - Authorizing a payment, scheduling a shipment and dispatching it do not continue a cancelled
//!   order. The check runs inside the lock, before the aggregate is read.
//! - A system actor cancelling an order already cancelled succeeds quietly, as a compensation
//!   repeated after a crash does. No one cancels an order whose shipment has left
//!   (`CancelOrderHandler` and `OrderCancellationGuard`).
//! - A tenant keeps one inventory per SKU, claimed once the aggregate accepts the creation
//!   (`CreateInventoryHandler`).
//! - A signed-in customer touches their own orders alone, checked once the order is read and
//!   before any other order rule (`OrderCommandAuthorization`). A draft names its customer
//!   itself.

use std::borrow::Cow;

use application::{AuthorizationMode, CommandContext, HandleError, Refusal, Rules, Verdict};
use billing::{Payment, PaymentCommand, PaymentError};
use fulfillment::{
    Inventory, InventoryCommand, InventoryError, InventoryEvent, Shipment, ShipmentCommand,
    ShipmentError, ShipmentStatus,
};
use kernel::{Aggregate, Command, DomainError, StreamId, TenantId, WorkflowLock};
use order_fulfillment::OrderFulfillment;
use sales::{CancelOrder, Order, OrderCommand, OrderError, OrderStatus};
use uuid::Uuid;

use crate::adapters::Adapters;
use crate::authorization::{self, Permission, Principal};
use crate::dispatch::Commerce;
use crate::order_lock::OrderLock;
use crate::skus::{SkuClaim, SkuRegistry};

const ORDER_CANCELLED: Refusal = Refusal {
    code: "order_cancelled",
    message: Cow::Borrowed("Cannot continue fulfillment of a cancelled order."),
};

const SHIPMENT_DISPATCHED: Refusal = Refusal {
    code: "shipment_dispatched",
    message: Cow::Borrowed("Cannot cancel an order whose shipment has already dispatched."),
};

/// The rules around one dispatch.
pub(crate) struct CommerceRules<'c, A: Adapters> {
    commerce: &'c Commerce<A>,
    /// The order lock the dispatch already runs under. A workflow's reaction holds its order's
    /// lock for the whole delivery, and the commands it sends for that order run inside it rather
    /// than wait for it. C# tracks the holder in an `AsyncLocal`; here the caller says so.
    held: Option<OrderLock>,
    /// Who the dispatch acts for, already authorized for the command.
    principal: &'c Principal,
    /// The permission the command required, named when the principal touches another
    /// customer's order.
    permission: Permission,
}

/// An order lock this dispatch took, if it took one, to let go of when the decision is done.
pub(crate) type Taken<A> = Option<<<A as Adapters>::Lock as WorkflowLock>::Held>;

impl<'c, A: Adapters> CommerceRules<'c, A> {
    pub(crate) fn new(
        commerce: &'c Commerce<A>,
        held: Option<OrderLock>,
        principal: &'c Principal,
        permission: Permission,
    ) -> Self {
        Self {
            commerce,
            held,
            principal,
            permission,
        }
    }

    /// C#'s `OrderCommandAuthorization.EnsureOwnership`. An order never created is left to the
    /// aggregate, which answers that it does not exist, as C#'s load answers before it checks.
    fn ensure_owner(
        &self,
        order: &Order,
        command: &OrderCommand,
    ) -> Result<(), HandleError<OrderError>> {
        let customer_id = match command {
            OrderCommand::DraftOrder(draft) => Some(draft.customer_id),
            _ => order.customer_id(),
        };
        match customer_id {
            Some(customer_id) if !self.principal.may_touch_orders_of(customer_id) => {
                Err(HandleError::Refused(Refusal {
                    code: authorization::FORBIDDEN,
                    message: Cow::Owned(authorization::command_refusal(
                        command.command_type(),
                        self.permission,
                    )),
                }))
            }
            _ => Ok(()),
        }
    }

    /// Takes the order's lock, unless this dispatch already runs under it.
    async fn hold<E: DomainError>(
        &self,
        tenant: TenantId,
        order_id: Uuid,
    ) -> Result<Taken<A>, HandleError<E>> {
        let lock = OrderLock::new(tenant, order_id);
        if self.held == Some(lock) {
            return Ok(None);
        }
        let taken = self
            .commerce
            .adapters()
            .lock()
            .hold(lock.key())
            .await
            .map_err(|error| HandleError::Rules(Box::new(error)))?;
        Ok(Some(taken))
    }

    async fn release<E: DomainError>(&self, taken: Taken<A>) -> Result<(), HandleError<E>> {
        let Some(taken) = taken else {
            return Ok(());
        };
        self.commerce
            .adapters()
            .lock()
            .release(taken)
            .await
            .map_err(|error| HandleError::Rules(Box::new(error)))
    }

    /// One aggregate as its stream holds it: the default state when the stream is empty.
    async fn load<B: Aggregate, E: DomainError>(
        &self,
        tenant: TenantId,
        id: Uuid,
    ) -> Result<B, HandleError<E>> {
        let stream = StreamId::new(B::STREAM_PREFIX, tenant, id);
        let (state, _) = self
            .commerce
            .handler()
            .load::<B>(&stream)
            .await
            .map_err(|error| HandleError::Rules(Box::new(error)))?;
        Ok(state)
    }

    /// The order whose fulfillment a shipment command continues: scheduling names it, and a
    /// dispatch finds it on the shipment, which never changes the order it carries. C# loads the
    /// shipment before it takes the lock, and a shipment that does not exist is not found, which
    /// is the shipment's own answer.
    async fn order_continued_by(
        &self,
        command: &ShipmentCommand,
        context: &CommandContext,
    ) -> Result<Option<Uuid>, HandleError<ShipmentError>> {
        match command {
            ShipmentCommand::ScheduleShipment(schedule) => Ok(Some(schedule.order_id)),
            ShipmentCommand::DispatchShipment(dispatch) => self
                .load::<Shipment, _>(context.tenant, dispatch.shipment_id)
                .await?
                .order_id()
                .map(Some)
                .ok_or(HandleError::Rejected(ShipmentError::NotCreated)),
            ShipmentCommand::DeliverShipment(_) | ShipmentCommand::ReturnShipment(_) => Ok(None),
        }
    }

    async fn refuse_a_cancelled_order<E: DomainError>(
        &self,
        tenant: TenantId,
        order_id: Uuid,
    ) -> Result<(), HandleError<E>> {
        let order = self.load::<Order, E>(tenant, order_id).await?;
        if order.status() == Some(OrderStatus::Cancelled) {
            return Err(HandleError::Refused(ORDER_CANCELLED));
        }
        Ok(())
    }

    async fn before_cancelling(
        &self,
        order: &Order,
        cancel: &CancelOrder,
        context: &CommandContext,
    ) -> Result<Verdict, HandleError<OrderError>> {
        let Some(status) = order.status() else {
            // An order that was never drafted: the aggregate answers.
            return Ok(Verdict::Decide);
        };
        if status == OrderStatus::Cancelled
            && context.authorization == AuthorizationMode::SystemActor
        {
            return Ok(Verdict::Quiet);
        }
        // The authoritative shipment, not the possibly delayed ShipmentDispatched event.
        let workflow = self
            .commerce
            .processes()
            .load::<OrderFulfillment>(context.tenant, cancel.order_id)
            .await
            .map_err(|error| HandleError::Rules(Box::new(error)))?;
        let Some(shipment_id) = workflow.state().shipment_id() else {
            return Ok(Verdict::Decide);
        };
        let shipment = self
            .load::<Shipment, OrderError>(context.tenant, shipment_id)
            .await?;
        if shipment
            .status()
            .is_some_and(|status| status != ShipmentStatus::Scheduled)
        {
            return Err(HandleError::Refused(SHIPMENT_DISPATCHED));
        }
        Ok(Verdict::Decide)
    }
}

impl<A: Adapters> Rules<Order> for CommerceRules<'_, A> {
    type Held = Taken<A>;

    async fn enter(
        &self,
        command: &OrderCommand,
        context: &CommandContext,
    ) -> Result<Taken<A>, HandleError<OrderError>> {
        self.hold(context.tenant, command.aggregate_id()).await
    }

    async fn before_decide(
        &self,
        order: &Order,
        command: &OrderCommand,
        context: &CommandContext,
    ) -> Result<Verdict, HandleError<OrderError>> {
        self.ensure_owner(order, command)?;
        match command {
            OrderCommand::CancelOrder(cancel) => {
                self.before_cancelling(order, cancel, context).await
            }
            _ => Ok(Verdict::Decide),
        }
    }

    async fn leave(&self, taken: Taken<A>) -> Result<(), HandleError<OrderError>> {
        self.release(taken).await
    }
}

impl<A: Adapters> Rules<Payment> for CommerceRules<'_, A> {
    type Held = Taken<A>;

    async fn enter(
        &self,
        command: &PaymentCommand,
        context: &CommandContext,
    ) -> Result<Taken<A>, HandleError<PaymentError>> {
        match command {
            PaymentCommand::AuthorizePayment(authorize) => {
                self.hold(context.tenant, authorize.order_id).await
            }
            _ => Ok(None),
        }
    }

    async fn before_load(
        &self,
        command: &PaymentCommand,
        context: &CommandContext,
    ) -> Result<(), HandleError<PaymentError>> {
        match command {
            PaymentCommand::AuthorizePayment(authorize) => {
                self.refuse_a_cancelled_order(context.tenant, authorize.order_id)
                    .await
            }
            _ => Ok(()),
        }
    }

    async fn leave(&self, taken: Taken<A>) -> Result<(), HandleError<PaymentError>> {
        self.release(taken).await
    }
}

impl<A: Adapters> Rules<Shipment> for CommerceRules<'_, A> {
    type Held = Taken<A>;

    async fn enter(
        &self,
        command: &ShipmentCommand,
        context: &CommandContext,
    ) -> Result<Taken<A>, HandleError<ShipmentError>> {
        match self.order_continued_by(command, context).await? {
            Some(order_id) => self.hold(context.tenant, order_id).await,
            None => Ok(None),
        }
    }

    async fn before_load(
        &self,
        command: &ShipmentCommand,
        context: &CommandContext,
    ) -> Result<(), HandleError<ShipmentError>> {
        match self.order_continued_by(command, context).await? {
            Some(order_id) => {
                self.refuse_a_cancelled_order(context.tenant, order_id)
                    .await
            }
            None => Ok(()),
        }
    }

    async fn leave(&self, taken: Taken<A>) -> Result<(), HandleError<ShipmentError>> {
        self.release(taken).await
    }
}

impl<A: Adapters> Rules<Inventory> for CommerceRules<'_, A> {
    type Held = ();

    async fn enter(
        &self,
        _: &InventoryCommand,
        _: &CommandContext,
    ) -> Result<(), HandleError<InventoryError>> {
        Ok(())
    }

    /// Claims a new inventory's SKU once the aggregate has accepted the creation, as C# claims it
    /// between `Inventory.Create` and the append, so a SKU the aggregate refuses is never claimed.
    async fn after_decide(
        &self,
        decided: &[InventoryEvent],
        context: &CommandContext,
    ) -> Result<(), HandleError<InventoryError>> {
        for event in decided {
            let InventoryEvent::InventoryCreated(created) = event else {
                continue;
            };
            let claim = self
                .commerce
                .adapters()
                .skus()
                .claim(context.tenant, created.inventory_id, &created.sku)
                .await
                .map_err(|error| HandleError::Rules(Box::new(error)))?;
            if claim == SkuClaim::Taken {
                return Err(HandleError::Refused(Refusal {
                    code: "sku_taken",
                    message: Cow::Owned(format!(
                        "SKU '{}' or inventory id '{}' is already assigned to another inventory \
                         mapping.",
                        created.sku, created.inventory_id
                    )),
                }));
            }
        }
        Ok(())
    }

    async fn leave(&self, (): ()) -> Result<(), HandleError<InventoryError>> {
        Ok(())
    }
}
