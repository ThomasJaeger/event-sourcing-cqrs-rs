//! The Inventory aggregate: the stock of one SKU and the reservations held against it. Patterns
//! from Chapters 7 and 9.

mod commands;
mod error;
mod events;

use std::collections::BTreeMap;

use kernel::{Aggregate, DecisionContext, StreamPrefix, Timestamp, UnexpectedEvent};
use shared_kernel::{is_blank, require_id, require_supported_text};
use uuid::Uuid;

pub use commands::{
    AdjustInventory, CreateInventory, InventoryCommand, ReleaseInventory, ReserveInventory,
};
pub use error::InventoryError;
pub use events::{
    InventoryAdjusted, InventoryCreated, InventoryEvent, InventoryReleased, InventoryReserved,
};

/// An inventory, as far as its decisions need to know it.
///
/// The state is the adjusted total and the active reservations; the available stock is the total
/// less every active reservation. Reasons and timestamps live in the events and the read models,
/// because no decision here reads them.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Inventory {
    created: Option<CreatedInventory>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct CreatedInventory {
    id: Uuid,
    // Every refusal names the SKU, and every adjustment and reservation records it.
    sku: String,
    // The sum of every adjustment, held to 32 bits by the range rule when it is decided.
    total: i32,
    // Keyed by line: a line holds at most one active reservation, and a release names only the
    // line.
    reservations: BTreeMap<Uuid, Reservation>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Reservation {
    order_id: Uuid,
    quantity: i32,
}

impl Aggregate for Inventory {
    const NAME: &'static str = "Inventory";
    const STREAM_PREFIX: StreamPrefix = StreamPrefix::aggregate("inventory");

    type Command = InventoryCommand;
    type Event = InventoryEvent;
    type Error = InventoryError;

    fn decide(
        &self,
        command: &InventoryCommand,
        context: &DecisionContext,
    ) -> Result<Vec<InventoryEvent>, InventoryError> {
        let now = context.now;
        let event = match command {
            InventoryCommand::CreateInventory(create) => self.create(create, now)?,
            InventoryCommand::AdjustInventory(adjust) => self.created()?.adjust(adjust, now)?,
            InventoryCommand::ReserveInventory(reserve) => self.created()?.reserve(reserve, now)?,
            InventoryCommand::ReleaseInventory(release) => self.created()?.release(release, now)?,
        };
        Ok(vec![event])
    }

    fn evolve(&mut self, event: &InventoryEvent) -> Result<(), UnexpectedEvent> {
        match &mut self.created {
            Some(inventory) => inventory.apply(event),
            None => match event {
                InventoryEvent::InventoryCreated(created) => {
                    self.created = Some(CreatedInventory::from(created));
                    Ok(())
                }
                _ => Err(crate::unexpected::<Self>(
                    event,
                    "the inventory has not been created",
                )),
            },
        }
    }
}

impl Inventory {
    // The C# reference leaves a second create of the same id to the event store's concurrency
    // check. Here it is a rule of its own, checked before anything about the request.
    fn create(
        &self,
        command: &CreateInventory,
        now: Timestamp,
    ) -> Result<InventoryEvent, InventoryError> {
        if let Some(inventory) = &self.created {
            return Err(InventoryError::AlreadyCreated {
                inventory_id: inventory.id,
            });
        }
        require_id(command.inventory_id, "Inventory id")?;
        if is_blank(&command.sku) {
            return Err(InventoryError::BlankSku);
        }
        require_supported_text(&command.sku, "SKU")?;
        Ok(InventoryEvent::InventoryCreated(InventoryCreated {
            inventory_id: command.inventory_id,
            sku: command.sku.clone(),
            created_utc: now,
        }))
    }

    fn created(&self) -> Result<&CreatedInventory, InventoryError> {
        self.created.as_ref().ok_or(InventoryError::NotCreated)
    }
}

impl CreatedInventory {
    fn adjust(
        &self,
        command: &AdjustInventory,
        now: Timestamp,
    ) -> Result<InventoryEvent, InventoryError> {
        let delta = command.quantity_delta;
        if delta == 0 {
            return Err(InventoryError::ZeroAdjustment {
                sku: self.sku.clone(),
            });
        }
        if is_blank(&command.reason) {
            return Err(InventoryError::BlankAdjustmentReason {
                sku: self.sku.clone(),
            });
        }
        require_supported_text(&command.reason, "Adjustment reason")?;
        if i64::from(self.total) + i64::from(delta) > i64::from(i32::MAX) {
            return Err(InventoryError::QuantityOutOfRange);
        }
        if self.available() + i64::from(delta) < 0 {
            return Err(InventoryError::AdjustmentExceedsAvailable {
                sku: self.sku.clone(),
                quantity_delta: delta,
            });
        }
        Ok(InventoryEvent::InventoryAdjusted(InventoryAdjusted {
            inventory_id: self.id,
            sku: self.sku.clone(),
            quantity_delta: delta,
            reason: command.reason.clone(),
            adjusted_utc: now,
        }))
    }

    fn reserve(
        &self,
        command: &ReserveInventory,
        now: Timestamp,
    ) -> Result<InventoryEvent, InventoryError> {
        require_id(command.order_id, "Order id")?;
        require_id(command.line_id, "Reservation line id")?;
        if command.quantity <= 0 {
            return Err(InventoryError::QuantityNotPositive {
                sku: self.sku.clone(),
            });
        }
        if self.reservations.contains_key(&command.line_id) {
            return Err(InventoryError::LineAlreadyReserved {
                sku: self.sku.clone(),
                line_id: command.line_id,
            });
        }
        let available = self.available();
        if i64::from(command.quantity) > available {
            return Err(InventoryError::InsufficientStock {
                quantity: command.quantity,
                sku: self.sku.clone(),
                line_id: command.line_id,
                available,
            });
        }
        Ok(InventoryEvent::InventoryReserved(InventoryReserved {
            inventory_id: self.id,
            order_id: command.order_id,
            line_id: command.line_id,
            sku: self.sku.clone(),
            quantity: command.quantity,
            reserved_utc: now,
        }))
    }

    // No rule refuses the nil line id here: no reservation can hold it, so it is refused as a
    // line with no active reservation, as in C# (model.md, hotspot 5).
    fn release(
        &self,
        command: &ReleaseInventory,
        now: Timestamp,
    ) -> Result<InventoryEvent, InventoryError> {
        if is_blank(&command.reason) {
            return Err(InventoryError::BlankReleaseReason {
                sku: self.sku.clone(),
            });
        }
        require_supported_text(&command.reason, "Release reason")?;
        let Some(reservation) = self.reservations.get(&command.line_id) else {
            return Err(InventoryError::NoActiveReservation {
                sku: self.sku.clone(),
                line_id: command.line_id,
            });
        };
        Ok(InventoryEvent::InventoryReleased(InventoryReleased {
            inventory_id: self.id,
            order_id: reservation.order_id,
            line_id: command.line_id,
            reason: command.reason.clone(),
            released_utc: now,
        }))
    }

    // In 64 bits, so neither the total less every reservation nor that plus a 32-bit delta can
    // overflow.
    fn available(&self) -> i64 {
        let reserved: i64 = self
            .reservations
            .values()
            .map(|reservation| i64::from(reservation.quantity))
            .sum();
        i64::from(self.total) - reserved
    }
}

impl From<&InventoryCreated> for CreatedInventory {
    fn from(event: &InventoryCreated) -> Self {
        Self {
            id: event.inventory_id,
            sku: event.sku.clone(),
            total: 0,
            reservations: BTreeMap::new(),
        }
    }
}

impl CreatedInventory {
    // Replay never re-checks a rule (Chapter 11). A total past 32 bits or a second reservation
    // for one line can only come from history written under other rules; the total saturates
    // rather than wrapping, and the later reservation of a line replaces the earlier one.
    fn apply(&mut self, event: &InventoryEvent) -> Result<(), UnexpectedEvent> {
        match event {
            InventoryEvent::InventoryCreated(_) => {
                return Err(crate::unexpected::<Inventory>(
                    event,
                    "the inventory is already created",
                ));
            }
            InventoryEvent::InventoryAdjusted(adjusted) => {
                self.total = self.total.saturating_add(adjusted.quantity_delta);
            }
            InventoryEvent::InventoryReserved(reserved) => {
                self.reservations.insert(
                    reserved.line_id,
                    Reservation {
                        order_id: reserved.order_id,
                        quantity: reserved.quantity,
                    },
                );
            }
            InventoryEvent::InventoryReleased(released) => {
                self.reservations.remove(&released.line_id);
            }
        }
        Ok(())
    }
}
