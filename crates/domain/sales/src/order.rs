//! The Order aggregate. Patterns from Chapters 7 and 9.

use std::fmt;

use kernel::{Aggregate, DecisionContext, EventCodec, StreamPrefix, Timestamp, UnexpectedEvent};
use shared_kernel::{
    Currency, Decimal, Money, MoneyError, require_address, require_amount, require_id, require_text,
};
use uuid::Uuid;

use crate::commands::{
    AddOrderLine, CancelOrder, DraftOrder, OrderCommand, RemoveOrderLine, SetOrderShippingAddress,
    ShipOrder,
};
use crate::error::{DraftAction, OrderError};
use crate::events::{
    OrderCancelled, OrderCompleted, OrderDrafted, OrderEvent, OrderLineAdded, OrderLineRemoved,
    OrderPlaced, OrderShipped, ShippingAddressSet,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OrderStatus {
    Draft,
    Placed,
    Cancelled,
    Shipped,
    Completed,
}

impl fmt::Display for OrderStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Draft => "Draft",
            Self::Placed => "Placed",
            Self::Cancelled => "Cancelled",
            Self::Shipped => "Shipped",
            Self::Completed => "Completed",
        })
    }
}

impl OrderStatus {
    /// The status whose name, as `Display` writes it, is `name`, compared as C#'s case-sensitive
    /// `Enum.Parse` compares it. The read models store a status by that name.
    pub fn named(name: &str) -> Option<Self> {
        [
            Self::Draft,
            Self::Placed,
            Self::Cancelled,
            Self::Shipped,
            Self::Completed,
        ]
        .into_iter()
        .find(|status| status.to_string() == name)
    }
}

/// An order, as far as its decisions need to know it.
///
/// The state holds only what some rule reads. The SKU and the address text live in the events
/// and the read models; no decision here depends on them, so they are not kept.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Order {
    drafted: Option<DraftedOrder>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct DraftedOrder {
    id: Uuid,
    customer_id: Uuid,
    status: OrderStatus,
    lines: Vec<Line>,
    has_shipping_address: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Line {
    line_id: Uuid,
    quantity: i32,
    unit_price: Money,
}

impl Aggregate for Order {
    const NAME: &'static str = "Order";
    const STREAM_PREFIX: StreamPrefix = StreamPrefix::aggregate("order");

    type Command = OrderCommand;
    type Event = OrderEvent;
    type Error = OrderError;

    fn decide(
        &self,
        command: &OrderCommand,
        context: &DecisionContext,
    ) -> Result<Vec<OrderEvent>, OrderError> {
        let now = context.now;
        let event = match command {
            OrderCommand::DraftOrder(draft) => self.draft(draft, context)?,
            OrderCommand::AddOrderLine(add) => self.drafted()?.add_line(add, now)?,
            OrderCommand::RemoveOrderLine(remove) => self.drafted()?.remove_line(remove, now)?,
            OrderCommand::SetOrderShippingAddress(set) => {
                self.drafted()?.set_shipping_address(set, now)?
            }
            OrderCommand::PlaceOrder(_) => self.drafted()?.place(now)?,
            OrderCommand::CancelOrder(cancel) => self.drafted()?.cancel(cancel, now)?,
            OrderCommand::ShipOrder(ship) => self.drafted()?.ship(ship, now)?,
            OrderCommand::MarkOrderCompleted(_) => self.drafted()?.complete(now)?,
        };
        Ok(vec![event])
    }

    fn evolve(&mut self, event: &OrderEvent) -> Result<(), UnexpectedEvent> {
        match &mut self.drafted {
            Some(order) => order.apply(event),
            None => match event {
                OrderEvent::OrderDrafted(drafted) => {
                    self.drafted = Some(DraftedOrder::from(drafted));
                    Ok(())
                }
                _ => Err(unexpected(event, "the order has not been drafted")),
            },
        }
    }
}

impl Order {
    /// Where the order stands, or `None` before it is drafted. The rules above the aggregate read
    /// it, as C#'s handlers read `Order.Status`.
    pub fn status(&self) -> Option<OrderStatus> {
        self.drafted.as_ref().map(|order| order.status)
    }

    /// The customer the order was drafted for, or `None` before it is drafted.
    pub fn customer_id(&self) -> Option<Uuid> {
        self.drafted.as_ref().map(|order| order.customer_id)
    }

    // The C# reference leaves a second draft of the same id to the event store's concurrency
    // check. Here it is a rule of its own, checked before anything about the request.
    fn draft(
        &self,
        command: &DraftOrder,
        context: &DecisionContext,
    ) -> Result<OrderEvent, OrderError> {
        if let Some(order) = &self.drafted {
            return Err(OrderError::AlreadyDrafted { order_id: order.id });
        }
        require_id(command.order_id, "Order id")?;
        require_id(command.customer_id, "Customer id")?;
        require_text(&context.source, "Order channel")?;
        Ok(OrderEvent::OrderDrafted(OrderDrafted {
            order_id: command.order_id,
            customer_id: command.customer_id,
            drafted_utc: context.now,
            channel: context.source.clone(),
        }))
    }

    fn drafted(&self) -> Result<&DraftedOrder, OrderError> {
        self.drafted.as_ref().ok_or(OrderError::NotCreated)
    }
}

impl DraftedOrder {
    fn add_line(&self, command: &AddOrderLine, now: Timestamp) -> Result<OrderEvent, OrderError> {
        self.require_draft(DraftAction::AddLine)?;
        require_id(command.line_id, "Order line id")?;
        require_text(&command.sku, "SKU")?;
        if command.quantity <= 0 {
            return Err(OrderError::QuantityNotPositive {
                line_id: command.line_id,
            });
        }
        if self.has_line(command.line_id) {
            return Err(OrderError::DuplicateLine {
                line_id: command.line_id,
                order_id: self.id,
            });
        }
        self.require_valid_line_price(command.quantity, &command.unit_price)?;
        Ok(OrderEvent::OrderLineAdded(OrderLineAdded {
            order_id: self.id,
            line_id: command.line_id,
            sku: command.sku.clone(),
            quantity: command.quantity,
            unit_price: command.unit_price,
            added_utc: now,
        }))
    }

    // The new line must keep the order total inside the monetary contract, so the check runs on
    // the total the order would have, not on the line alone.
    fn require_valid_line_price(
        &self,
        quantity: i32,
        unit_price: &Money,
    ) -> Result<(), OrderError> {
        require_amount(unit_price, "Unit price")?;
        if unit_price.is_negative() {
            return Err(OrderError::NegativeUnitPrice);
        }
        if unit_price.currency() != Currency::USD {
            return Err(OrderError::CurrencyNotUsd);
        }
        let subtotal = unit_price.multiplied_by(Decimal::from(quantity))?;
        require_amount(&self.total()?.checked_add(&subtotal)?, "Order total")?;
        Ok(())
    }

    fn remove_line(
        &self,
        command: &RemoveOrderLine,
        now: Timestamp,
    ) -> Result<OrderEvent, OrderError> {
        self.require_draft(DraftAction::RemoveLine)?;
        if !self.has_line(command.line_id) {
            return Err(OrderError::LineNotFound {
                line_id: command.line_id,
                order_id: self.id,
            });
        }
        Ok(OrderEvent::OrderLineRemoved(OrderLineRemoved {
            order_id: self.id,
            line_id: command.line_id,
            removed_utc: now,
        }))
    }

    fn set_shipping_address(
        &self,
        command: &SetOrderShippingAddress,
        now: Timestamp,
    ) -> Result<OrderEvent, OrderError> {
        self.require_draft(DraftAction::SetShippingAddress)?;
        require_address(&command.shipping_address)?;
        Ok(OrderEvent::ShippingAddressSet(ShippingAddressSet {
            order_id: self.id,
            shipping_address: command.shipping_address.clone(),
            set_utc: now,
        }))
    }

    fn place(&self, now: Timestamp) -> Result<OrderEvent, OrderError> {
        self.require_draft(DraftAction::Place)?;
        if self.lines.is_empty() {
            return Err(OrderError::NoLines { order_id: self.id });
        }
        if !self.has_shipping_address {
            return Err(OrderError::ShippingAddressMissing { order_id: self.id });
        }
        Ok(OrderEvent::OrderPlaced(OrderPlaced {
            order_id: self.id,
            customer_id: self.customer_id,
            total: self.total()?,
            placed_utc: now,
        }))
    }

    fn cancel(&self, command: &CancelOrder, now: Timestamp) -> Result<OrderEvent, OrderError> {
        let order_id = self.id;
        match self.status {
            OrderStatus::Cancelled => return Err(OrderError::AlreadyCancelled { order_id }),
            OrderStatus::Shipped => return Err(OrderError::AlreadyShipped { order_id }),
            OrderStatus::Completed => return Err(OrderError::AlreadyCompleted { order_id }),
            OrderStatus::Draft | OrderStatus::Placed => {}
        }
        require_text(&command.reason, "Cancellation reason")?;
        Ok(OrderEvent::OrderCancelled(OrderCancelled {
            order_id,
            reason: command.reason.clone(),
            issued_by_user_id: command.issued_by_user_id,
            cancelled_utc: now,
        }))
    }

    fn ship(&self, command: &ShipOrder, now: Timestamp) -> Result<OrderEvent, OrderError> {
        if self.status != OrderStatus::Placed {
            return Err(OrderError::NotPlaced {
                order_id: self.id,
                status: self.status,
            });
        }
        require_text(&command.carrier, "Carrier")?;
        require_text(&command.tracking_number, "Tracking number")?;
        Ok(OrderEvent::OrderShipped(OrderShipped {
            order_id: self.id,
            carrier: command.carrier.clone(),
            tracking_number: command.tracking_number.clone(),
            shipped_utc: now,
        }))
    }

    // Fulfillment completes an order once its shipment is delivered. Sales may or may not have
    // recorded the shipment first; both paths end at Completed.
    fn complete(&self, now: Timestamp) -> Result<OrderEvent, OrderError> {
        if !matches!(self.status, OrderStatus::Placed | OrderStatus::Shipped) {
            return Err(OrderError::CannotComplete {
                order_id: self.id,
                status: self.status,
            });
        }
        Ok(OrderEvent::OrderCompleted(OrderCompleted {
            order_id: self.id,
            completed_utc: now,
        }))
    }

    fn require_draft(&self, action: DraftAction) -> Result<(), OrderError> {
        if self.status != OrderStatus::Draft {
            return Err(OrderError::NotDraft {
                action,
                order_id: self.id,
                status: self.status,
            });
        }
        Ok(())
    }

    fn has_line(&self, line_id: Uuid) -> bool {
        self.lines.iter().any(|line| line.line_id == line_id)
    }

    // Each subtotal rounds to the currency's precision before the sum, as in the C# order.
    fn total(&self) -> Result<Money, MoneyError> {
        self.lines
            .iter()
            .try_fold(Money::zero(Currency::USD), |sum, line| {
                sum.checked_add(
                    &line
                        .unit_price
                        .multiplied_by(Decimal::from(line.quantity))?,
                )
            })
    }
}

impl From<&OrderDrafted> for DraftedOrder {
    fn from(event: &OrderDrafted) -> Self {
        Self {
            id: event.order_id,
            customer_id: event.customer_id,
            status: OrderStatus::Draft,
            lines: Vec::new(),
            has_shipping_address: false,
        }
    }
}

impl DraftedOrder {
    fn apply(&mut self, event: &OrderEvent) -> Result<(), UnexpectedEvent> {
        match event {
            OrderEvent::OrderDrafted(_) => {
                return Err(unexpected(event, "the order is already drafted"));
            }
            OrderEvent::OrderLineAdded(added) => self.lines.push(Line {
                line_id: added.line_id,
                quantity: added.quantity,
                unit_price: added.unit_price,
            }),
            OrderEvent::OrderLineRemoved(removed) => {
                self.lines.retain(|line| line.line_id != removed.line_id);
            }
            OrderEvent::ShippingAddressSet(_) => self.has_shipping_address = true,
            OrderEvent::OrderPlaced(_) => self.status = OrderStatus::Placed,
            OrderEvent::OrderCancelled(_) => self.status = OrderStatus::Cancelled,
            OrderEvent::OrderShipped(_) => self.status = OrderStatus::Shipped,
            OrderEvent::OrderCompleted(_) => self.status = OrderStatus::Completed,
        }
        Ok(())
    }
}

fn unexpected(event: &OrderEvent, reason: &'static str) -> UnexpectedEvent {
    UnexpectedEvent {
        aggregate: Order::NAME,
        event_type: event.event_type(),
        reason,
    }
}
