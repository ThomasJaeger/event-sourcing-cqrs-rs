//! An order's history, one step per recorded event, each with the order as it stood after it:
//! C#'s `OrderHistoryReader`. Each step is the replay Chapter 9 teaches, stopped one event later
//! than the step before. No repository, command or projection runs on this path.
//!
//! One bounded window of the stream is read and every event in it is decoded before any of them
//! is interpreted, so the checks fail in C#'s order: an event that does not read, then a stream
//! that does not open with the order's draft, then a stream too long to rebuild, then an event
//! out of place.

use access::UserRolesEvent;
use billing::PaymentEvent;
use fulfillment::{InventoryEvent, ShipmentEvent};
use kernel::{
    Aggregate, BoxError, CodecError, EventCodec, EventStore, ReadError, RecordedEvent, StreamId,
    TenantId, Timestamp,
};
use sales::{Order, OrderDrafted, OrderEvent, OrderStatus};
use shared_kernel::{Address, Currency, Decimal, Money, MoneyError};
use uuid::Uuid;

/// The most events a history rebuilds: C#'s `StreamVersionRange.MaxCount`. A longer stream is
/// left to the event tools, so a query never loads an unbounded stream.
pub const MAX_HISTORY_EVENTS: u32 = 500;

/// An order's history: C#'s `OrderHistoryView`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrderHistoryView {
    pub order_id: Uuid,
    pub steps: Vec<OrderHistoryStep>,
    /// The order's stream, given only to a signed-in user who may open the admin console, whose
    /// event tools inspect it. The console checks the user again when the link is opened.
    pub inspection_stream_id: Option<StreamId>,
}

/// One recorded event and the order as it stood after it: C#'s `OrderHistoryStep`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrderHistoryStep {
    pub version: u32,
    /// When the event occurred, as the events table records it.
    pub occurred_utc: Timestamp,
    pub description: String,
    pub snapshot: OrderSnapshot,
    pub total: Money,
}

/// The order after a step: C#'s `OrderSnapshot`, every field its `Order.Apply` changes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrderSnapshot {
    pub order_id: Uuid,
    pub customer_id: Uuid,
    pub status: OrderStatus,
    /// The lines in the order they were added.
    pub lines: Vec<OrderSnapshotLine>,
    pub shipping_address: Option<Address>,
}

/// A line of the snapshot: C#'s `OrderLine`, with the subtotal it computes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrderSnapshotLine {
    pub line_id: Uuid,
    pub sku: String,
    pub quantity: i32,
    pub unit_price: Money,
    /// The unit price times the quantity, rounded to the currency's precision.
    pub subtotal: Money,
}

/// Why an order's history was not rebuilt.
#[derive(Debug, thiserror::Error)]
pub(crate) enum HistoryError {
    #[error("the order's stream holds more than {MAX_HISTORY_EVENTS} events")]
    TooLong,
    #[error(transparent)]
    Incomplete(#[from] IncompleteHistory),
    #[error("the order's stream could not be read")]
    Storage(#[source] ReadError),
}

/// What keeps an order's stream from being rebuilt into its history. The client is told only
/// that it cannot be; this is for the operator who inspects the stream.
#[derive(Debug, thiserror::Error)]
pub enum IncompleteHistory {
    #[error("the event at global position {global_position} does not read")]
    Unreadable {
        global_position: i64,
        #[source]
        source: BoxError,
    },
    #[error("the stream does not open with this order's draft")]
    NoDraft,
    #[error("the event at version {version} is out of place: {why}")]
    OutOfPlace { version: u32, why: &'static str },
    #[error("the order cannot hold the event at version {version}")]
    Refused {
        version: u32,
        #[source]
        source: MoneyError,
    },
}

/// The order's history in the tenant, `None` when the tenant holds no such order. When `owner`
/// is given, the history must be theirs or it is `None` too, and ownership is read before the
/// rest: a stranger's malformed or oversized history must look like a missing order.
pub(crate) async fn read<S: EventStore>(
    store: &S,
    tenant: TenantId,
    order_id: Uuid,
    owner: Option<Uuid>,
) -> Result<Option<Vec<OrderHistoryStep>>, HistoryError> {
    let stream = StreamId::new(Order::STREAM_PREFIX, tenant, order_id);
    if let Some(owner) = owner
        && !owned_by(store, &stream, order_id, owner).await?
    {
        return Ok(None);
    }
    let window = store
        .read_stream_window(&stream, MAX_HISTORY_EVENTS)
        .await
        .map_err(unreadable)?;
    let events = window
        .events
        .iter()
        .map(|recorded| decode(recorded).map(|event| (recorded, event)))
        .collect::<Result<Vec<_>, _>>()?;
    let Some((first, event)) = events.first() else {
        return Ok(None);
    };
    let draft = opening_draft(first, event, &stream, order_id).ok_or(IncompleteHistory::NoDraft)?;
    if owner.is_some_and(|owner| draft.customer_id != owner) {
        return Ok(None);
    }
    if window.has_more || events.len() > MAX_HISTORY_EVENTS as usize {
        return Err(HistoryError::TooLong);
    }
    Ok(Some(rebuild(&events, &stream, order_id)?))
}

/// Whether the stream opens with the owner's draft of this order. A first event that does not
/// read, or is not that draft, proves nothing, so it is not theirs.
async fn owned_by<S: EventStore>(
    store: &S,
    stream: &StreamId,
    order_id: Uuid,
    owner: Uuid,
) -> Result<bool, HistoryError> {
    let window = match store.read_stream_window(stream, 1).await {
        Ok(window) => window,
        Err(ReadError::MalformedRow { .. }) => return Ok(false),
        Err(error) => return Err(HistoryError::Storage(error)),
    };
    let Some(first) = window.events.first() else {
        return Ok(false);
    };
    Ok(decode(first).ok().is_some_and(|event| {
        opening_draft(first, &event, stream, order_id)
            .is_some_and(|draft| draft.customer_id == owner)
    }))
}

/// An event from the order's stream, read as C#'s aggregate event registry reads it: every
/// context's events read, so another aggregate's event here reads too, and only its place in an
/// order's stream is wrong.
enum StreamEvent {
    Order(OrderEvent),
    OtherAggregate,
}

fn decode(recorded: &RecordedEvent) -> Result<StreamEvent, IncompleteHistory> {
    let read = match decoded_by::<OrderEvent>(recorded) {
        Some(order) => order.map(StreamEvent::Order),
        None => read_by::<InventoryEvent>(recorded)
            .or_else(|| read_by::<ShipmentEvent>(recorded))
            .or_else(|| read_by::<PaymentEvent>(recorded))
            .or_else(|| read_by::<UserRolesEvent>(recorded))
            .unwrap_or_else(|| {
                Err(CodecError::UnknownEventType {
                    event_type: recorded.event_type.clone(),
                })
            })
            .map(|()| StreamEvent::OtherAggregate),
    };
    read.map_err(|error| IncompleteHistory::Unreadable {
        global_position: recorded.global_position,
        source: Box::new(error),
    })
}

/// The event as `C` decodes it, if `C` knows its type.
fn decoded_by<C: EventCodec>(recorded: &RecordedEvent) -> Option<Result<C, CodecError>> {
    C::current_version(&recorded.event_type).map(|_| {
        C::decode(
            &recorded.event_type,
            recorded.event_version,
            &recorded.payload,
        )
    })
}

/// Whether `C` reads the event, if `C` knows its type.
fn read_by<C: EventCodec>(recorded: &RecordedEvent) -> Option<Result<(), CodecError>> {
    decoded_by::<C>(recorded).map(|decoded| decoded.map(|_| ()))
}

fn unreadable(error: ReadError) -> HistoryError {
    match error {
        ReadError::MalformedRow {
            global_position, ..
        } => HistoryError::Incomplete(IncompleteHistory::Unreadable {
            global_position,
            source: Box::new(error),
        }),
        error => HistoryError::Storage(error),
    }
}

/// The draft the stream opens with, if its first event is this order's draft at version 1 in
/// this stream and tenant: C#'s `RequireDraft`.
fn opening_draft<'a>(
    recorded: &RecordedEvent,
    event: &'a StreamEvent,
    stream: &StreamId,
    order_id: Uuid,
) -> Option<&'a OrderDrafted> {
    match event {
        StreamEvent::Order(OrderEvent::OrderDrafted(draft))
            if recorded.stream_version == 1
                && recorded.stream_id == *stream
                && recorded.metadata.tenant == stream.tenant()
                && draft.order_id == order_id =>
        {
            Some(draft)
        }
        _ => None,
    }
}

fn rebuild(
    events: &[(&RecordedEvent, StreamEvent)],
    stream: &StreamId,
    order_id: Uuid,
) -> Result<Vec<OrderHistoryStep>, IncompleteHistory> {
    let mut order = HistoricOrder::new();
    let mut steps = Vec::with_capacity(events.len());
    for (index, (recorded, event)) in events.iter().enumerate() {
        let version = recorded.stream_version;
        let out_of_place = |why| IncompleteHistory::OutOfPlace { version, why };
        if recorded.stream_id != *stream {
            return Err(out_of_place("it belongs to another stream"));
        }
        if recorded.metadata.tenant != stream.tenant() {
            return Err(out_of_place("its metadata names another tenant"));
        }
        if u64::from(version) != index as u64 + 1 {
            return Err(out_of_place("its version does not follow the one before"));
        }
        let StreamEvent::Order(event) = event else {
            return Err(out_of_place("it is another aggregate's event"));
        };
        if order_id_of(event) != order_id {
            return Err(out_of_place("it names another order"));
        }
        order.admit(event, index).map_err(out_of_place)?;

        let description = order.describe(event);
        order.apply(event);
        let (snapshot, total) = order
            .snapshot()
            .map_err(|source| IncompleteHistory::Refused { version, source })?;
        steps.push(OrderHistoryStep {
            version,
            occurred_utc: recorded.occurred_utc,
            description,
            snapshot,
            total,
        });
    }
    Ok(steps)
}

fn order_id_of(event: &OrderEvent) -> Uuid {
    match event {
        OrderEvent::OrderDrafted(event) => event.order_id,
        OrderEvent::OrderLineAdded(event) => event.order_id,
        OrderEvent::OrderLineRemoved(event) => event.order_id,
        OrderEvent::ShippingAddressSet(event) => event.order_id,
        OrderEvent::OrderPlaced(event) => event.order_id,
        OrderEvent::OrderCancelled(event) => event.order_id,
        OrderEvent::OrderShipped(event) => event.order_id,
        OrderEvent::OrderCompleted(event) => event.order_id,
    }
}

/// The order as its history sees it: everything C#'s `Order` keeps, the SKUs and the address
/// included, which the aggregate here does not keep because no decision reads them.
#[derive(Debug)]
struct HistoricOrder {
    order_id: Uuid,
    customer_id: Uuid,
    status: OrderStatus,
    lines: Vec<HistoricLine>,
    shipping_address: Option<Address>,
}

#[derive(Debug)]
struct HistoricLine {
    line_id: Uuid,
    sku: String,
    quantity: i32,
    unit_price: Money,
}

impl HistoricOrder {
    /// The order before its draft is applied, as C#'s `new Order()` is: empty ids, and the
    /// status its enum defaults to.
    fn new() -> Self {
        Self {
            order_id: Uuid::nil(),
            customer_id: Uuid::nil(),
            status: OrderStatus::Draft,
            lines: Vec::new(),
            shipping_address: None,
        }
    }

    /// Refuses an event the order's states cannot tell apart from another: a second draft, or a
    /// line added while a line with its id is still held. Removing a line releases its id. Today's
    /// command rules are not run again against stored events.
    fn admit(&self, event: &OrderEvent, index: usize) -> Result<(), &'static str> {
        match event {
            OrderEvent::OrderDrafted(_) if index > 0 => Err("the order is drafted again"),
            OrderEvent::OrderLineAdded(added) if self.line(added.line_id).is_some() => {
                Err("it adds a line the order already holds")
            }
            _ => Ok(()),
        }
    }

    /// What the event did, in C#'s words, read against the order before it.
    fn describe(&self, event: &OrderEvent) -> String {
        match event {
            OrderEvent::OrderDrafted(_) => "Order draft created".to_owned(),
            OrderEvent::OrderLineAdded(added) => {
                format!("Added {} × {}", added.quantity, added.sku)
            }
            OrderEvent::OrderLineRemoved(removed) => match self.line(removed.line_id) {
                Some(line) => format!("Removed {} × {}", line.quantity, line.sku),
                None => "Item removed".to_owned(),
            },
            OrderEvent::ShippingAddressSet(set) => format!(
                "Shipping address set to {}, {}",
                set.shipping_address.street, set.shipping_address.city
            ),
            OrderEvent::OrderPlaced(_) => "Order placed".to_owned(),
            OrderEvent::OrderCancelled(cancelled) => {
                format!("Order cancelled: {}", cancelled.reason)
            }
            OrderEvent::OrderShipped(shipped) => format!(
                "Order shipped with {}; tracking {}",
                shipped.carrier, shipped.tracking_number
            ),
            OrderEvent::OrderCompleted(_) => "Order completed".to_owned(),
        }
    }

    /// C#'s `Order.Apply`.
    fn apply(&mut self, event: &OrderEvent) {
        match event {
            OrderEvent::OrderDrafted(drafted) => {
                self.order_id = drafted.order_id;
                self.customer_id = drafted.customer_id;
                self.status = OrderStatus::Draft;
            }
            OrderEvent::OrderLineAdded(added) => self.lines.push(HistoricLine {
                line_id: added.line_id,
                sku: added.sku.clone(),
                quantity: added.quantity,
                unit_price: added.unit_price,
            }),
            OrderEvent::OrderLineRemoved(removed) => {
                self.lines.retain(|line| line.line_id != removed.line_id);
            }
            OrderEvent::ShippingAddressSet(set) => {
                self.shipping_address = Some(set.shipping_address.clone());
            }
            OrderEvent::OrderPlaced(_) => self.status = OrderStatus::Placed,
            OrderEvent::OrderCancelled(_) => self.status = OrderStatus::Cancelled,
            OrderEvent::OrderShipped(_) => self.status = OrderStatus::Shipped,
            OrderEvent::OrderCompleted(_) => self.status = OrderStatus::Completed,
        }
    }

    fn line(&self, line_id: Uuid) -> Option<&HistoricLine> {
        self.lines.iter().find(|line| line.line_id == line_id)
    }

    /// The snapshot and C#'s `Order.Total`: each subtotal rounded to its currency's precision,
    /// summed onto zero dollars, so a line in any other currency cannot be totalled.
    fn snapshot(&self) -> Result<(OrderSnapshot, Money), MoneyError> {
        let lines = self
            .lines
            .iter()
            .map(|line| {
                Ok(OrderSnapshotLine {
                    line_id: line.line_id,
                    sku: line.sku.clone(),
                    quantity: line.quantity,
                    unit_price: line.unit_price,
                    subtotal: line
                        .unit_price
                        .multiplied_by(Decimal::from(line.quantity))?,
                })
            })
            .collect::<Result<Vec<_>, MoneyError>>()?;
        let total = lines
            .iter()
            .try_fold(Money::zero(Currency::USD), |sum, line| {
                sum.checked_add(&line.subtotal)
            })?;
        let snapshot = OrderSnapshot {
            order_id: self.order_id,
            customer_id: self.customer_id,
            status: self.status,
            lines,
            shipping_address: self.shipping_address.clone(),
        };
        Ok((snapshot, total))
    }
}
