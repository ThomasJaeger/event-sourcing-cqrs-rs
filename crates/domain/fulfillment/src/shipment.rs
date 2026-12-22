//! The Shipment aggregate: the reserved lines of one order on their way to the customer.
//! Patterns from Chapters 7 and 9.

mod commands;
mod error;
mod events;

use std::collections::BTreeSet;
use std::fmt;

use kernel::{Aggregate, DecisionContext, StreamPrefix, Timestamp, UnexpectedEvent};
use shared_kernel::{is_blank, require_address, require_id, require_supported_text, require_text};
use uuid::Uuid;

pub use commands::{
    DeliverShipment, DispatchShipment, ReturnShipment, ScheduleShipment, ShipmentCommand,
};
pub use error::ShipmentError;
pub use events::{
    ShipmentDelivered, ShipmentDispatched, ShipmentEvent, ShipmentLine, ShipmentReturned,
    ShipmentScheduled,
};

/// Where a shipment is on its way to the customer and back.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShipmentStatus {
    Scheduled,
    Dispatched,
    Delivered,
    Returned,
}

impl fmt::Display for ShipmentStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Scheduled => "Scheduled",
            Self::Dispatched => "Dispatched",
            Self::Delivered => "Delivered",
            Self::Returned => "Returned",
        })
    }
}

/// A shipment, as far as its decisions need to know it.
///
/// Every decision after scheduling reads only the shipment's status. The order, the destination
/// and the lines live in the events and the read models.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Shipment {
    scheduled: Option<ScheduledShipment>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ScheduledShipment {
    id: Uuid,
    /// The order the shipment carries, which the order lock is taken for (ADR 0008).
    order_id: Uuid,
    status: ShipmentStatus,
}

impl Aggregate for Shipment {
    const NAME: &'static str = "Shipment";
    const STREAM_PREFIX: StreamPrefix = StreamPrefix::aggregate("shipment");

    type Command = ShipmentCommand;
    type Event = ShipmentEvent;
    type Error = ShipmentError;

    fn decide(
        &self,
        command: &ShipmentCommand,
        context: &DecisionContext,
    ) -> Result<Vec<ShipmentEvent>, ShipmentError> {
        let now = context.now;
        let event = match command {
            ShipmentCommand::ScheduleShipment(schedule) => self.schedule(schedule, now)?,
            ShipmentCommand::DispatchShipment(dispatch) => {
                self.scheduled()?.dispatch(dispatch, now)?
            }
            ShipmentCommand::DeliverShipment(_) => self.scheduled()?.deliver(now)?,
            ShipmentCommand::ReturnShipment(request) => {
                self.scheduled()?.return_shipment(request, now)?
            }
        };
        Ok(vec![event])
    }

    fn evolve(&mut self, event: &ShipmentEvent) -> Result<(), UnexpectedEvent> {
        match &mut self.scheduled {
            Some(shipment) => shipment.apply(event),
            None => match event {
                ShipmentEvent::ShipmentScheduled(scheduled) => {
                    self.scheduled = Some(ScheduledShipment {
                        id: scheduled.shipment_id,
                        order_id: scheduled.order_id,
                        status: ShipmentStatus::Scheduled,
                    });
                    Ok(())
                }
                _ => Err(crate::unexpected::<Self>(
                    event,
                    "the shipment has not been scheduled",
                )),
            },
        }
    }
}

impl Shipment {
    /// Where the shipment is, or `None` before it is scheduled. The order cancellation rule reads
    /// it, as C#'s guard reads `Shipment.Status`.
    pub fn status(&self) -> Option<ShipmentStatus> {
        self.scheduled.as_ref().map(|shipment| shipment.status)
    }

    /// The order the shipment carries, or `None` before it is scheduled.
    pub fn order_id(&self) -> Option<Uuid> {
        self.scheduled.as_ref().map(|shipment| shipment.order_id)
    }

    // The C# reference leaves a second schedule of the same id to the event store's concurrency
    // check. Here it is a rule of its own, checked before anything about the request.
    fn schedule(
        &self,
        command: &ScheduleShipment,
        now: Timestamp,
    ) -> Result<ShipmentEvent, ShipmentError> {
        if let Some(shipment) = &self.scheduled {
            return Err(ShipmentError::AlreadyScheduled {
                shipment_id: shipment.id,
            });
        }
        require_id(command.shipment_id, "Shipment id")?;
        require_id(command.order_id, "Order id")?;
        require_address(&command.destination)?;
        require_lines(command.order_id, &command.lines)?;
        Ok(ShipmentEvent::ShipmentScheduled(ShipmentScheduled {
            shipment_id: command.shipment_id,
            order_id: command.order_id,
            destination: command.destination.clone(),
            lines: command.lines.clone(),
            scheduled_utc: now,
        }))
    }

    fn scheduled(&self) -> Result<&ScheduledShipment, ShipmentError> {
        self.scheduled.as_ref().ok_or(ShipmentError::NotCreated)
    }
}

// Each line passes every check before the next line is looked at, so the error names the first
// bad line rather than the first broken rule across all of them.
fn require_lines(order_id: Uuid, lines: &[ShipmentLine]) -> Result<(), ShipmentError> {
    if lines.is_empty() {
        return Err(ShipmentError::NoLines);
    }
    let mut seen = BTreeSet::new();
    for line in lines {
        if line.quantity <= 0 {
            return Err(ShipmentError::QuantityNotPositive);
        }
        require_id(line.line_id, "Shipment line id")?;
        if line.order_id != order_id || !seen.insert(line.line_id) {
            return Err(ShipmentError::ForeignOrDuplicateLine);
        }
        require_text(&line.sku, "Shipment SKU")?;
    }
    Ok(())
}

impl ScheduledShipment {
    fn dispatch(
        &self,
        command: &DispatchShipment,
        now: Timestamp,
    ) -> Result<ShipmentEvent, ShipmentError> {
        if self.status != ShipmentStatus::Scheduled {
            return Err(ShipmentError::CannotDispatch {
                shipment_id: self.id,
                status: self.status,
            });
        }
        if is_blank(&command.carrier_reference) {
            return Err(ShipmentError::BlankCarrierReference {
                shipment_id: self.id,
            });
        }
        require_supported_text(&command.carrier_reference, "Carrier reference")?;
        Ok(ShipmentEvent::ShipmentDispatched(ShipmentDispatched {
            shipment_id: self.id,
            carrier_reference: command.carrier_reference.clone(),
            dispatched_utc: now,
        }))
    }

    fn deliver(&self, now: Timestamp) -> Result<ShipmentEvent, ShipmentError> {
        if self.status != ShipmentStatus::Dispatched {
            return Err(ShipmentError::CannotDeliver {
                shipment_id: self.id,
                status: self.status,
            });
        }
        Ok(ShipmentEvent::ShipmentDelivered(ShipmentDelivered {
            shipment_id: self.id,
            delivered_utc: now,
        }))
    }

    // Returns are strict: a shipment still in transit cannot be returned (model.md, hotspot 7).
    fn return_shipment(
        &self,
        command: &ReturnShipment,
        now: Timestamp,
    ) -> Result<ShipmentEvent, ShipmentError> {
        if self.status != ShipmentStatus::Delivered {
            return Err(ShipmentError::CannotReturn {
                shipment_id: self.id,
                status: self.status,
            });
        }
        if is_blank(&command.reason) {
            return Err(ShipmentError::BlankReturnReason {
                shipment_id: self.id,
            });
        }
        require_supported_text(&command.reason, "Return reason")?;
        Ok(ShipmentEvent::ShipmentReturned(ShipmentReturned {
            shipment_id: self.id,
            reason: command.reason.clone(),
            returned_utc: now,
        }))
    }
}

impl ScheduledShipment {
    // Replay records where the shipment went without asking whether it was allowed to go there:
    // history written under other rules must still load (Chapter 11).
    fn apply(&mut self, event: &ShipmentEvent) -> Result<(), UnexpectedEvent> {
        self.status = match event {
            ShipmentEvent::ShipmentScheduled(_) => {
                return Err(crate::unexpected::<Shipment>(
                    event,
                    "the shipment is already scheduled",
                ));
            }
            ShipmentEvent::ShipmentDispatched(_) => ShipmentStatus::Dispatched,
            ShipmentEvent::ShipmentDelivered(_) => ShipmentStatus::Delivered,
            ShipmentEvent::ShipmentReturned(_) => ShipmentStatus::Returned,
        };
        Ok(())
    }
}
