//! Which change each event makes to the inventory dashboard.

use fulfillment::{
    InventoryAdjusted, InventoryCreated, InventoryEvent, InventoryReleased, InventoryReserved,
};
use kernel::{CodecError, EventCodec, EventPayload, Timestamp};
use projection::{Delivery, Notification, ProjectedEvent, Projection};
use uuid::Uuid;

/// The inventory dashboard's projection. Its name is the C# projection's, so the two editions
/// share one checkpoint over one table.
#[derive(Debug)]
pub struct InventoryDashboardProjection;

impl Projection for InventoryDashboardProjection {
    const NAME: &'static str = "inventory-dashboard";

    type Event = InventoryDashboardEvent;
    type Change = InventoryDashboardChange;

    fn project(event: InventoryDashboardEvent, delivery: &Delivery) -> InventoryDashboardChange {
        // A row's last update is system time, the instant the event was recorded. A
        // reservation's own time is business time, from the payload.
        let last_updated_utc = delivery.occurred_utc;
        match event {
            InventoryDashboardEvent::InventoryCreated(created) => InventoryDashboardChange::List {
                inventory_id: created.inventory_id,
                sku: created.sku,
                last_updated_utc,
            },
            InventoryDashboardEvent::InventoryAdjusted(adjusted) => {
                InventoryDashboardChange::Adjust {
                    inventory_id: adjusted.inventory_id,
                    delta: adjusted.quantity_delta,
                    last_updated_utc,
                }
            }
            InventoryDashboardEvent::InventoryReserved(reserved) => {
                InventoryDashboardChange::Reserve {
                    line: ReservedLine {
                        inventory_id: reserved.inventory_id,
                        order_id: reserved.order_id,
                        line_id: reserved.line_id,
                    },
                    quantity: reserved.quantity,
                    reserved_utc: reserved.reserved_utc,
                    last_updated_utc,
                }
            }
            InventoryDashboardEvent::InventoryReleased(released) => {
                InventoryDashboardChange::Release {
                    line: ReservedLine {
                        inventory_id: released.inventory_id,
                        order_id: released.order_id,
                        line_id: released.line_id,
                    },
                    last_updated_utc,
                }
            }
        }
    }
}

/// One change to the inventory dashboard.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InventoryDashboardChange {
    /// List an inventory's SKU with nothing on hand or reserved. An inventory the tenant already
    /// lists keeps its row, and so does the inventory that listed the SKU first: a second
    /// inventory created for the same SKU gets no row. The readers are told either way, as C#
    /// tells them.
    List {
        inventory_id: Uuid,
        sku: String,
        last_updated_utc: Timestamp,
    },
    /// Move a listed inventory's stock on hand by a signed delta. An inventory the tenant does not
    /// list changes nothing and tells nobody. A sum the column cannot hold fails.
    Adjust {
        inventory_id: Uuid,
        delta: i32,
        last_updated_utc: Timestamp,
    },
    /// Add a reservation's quantity to a listed inventory's stock reserved, and record the line's
    /// reservation so its release can give the quantity back. A line already recorded keeps its
    /// first record while the stock reserved still grows, as C#'s two statements leave it. The
    /// record is kept even for an inventory the tenant does not list, and then nobody is told.
    Reserve {
        line: ReservedLine,
        quantity: i32,
        reserved_utc: Timestamp,
        last_updated_utc: Timestamp,
    },
    /// Take what the line's record holds off the inventory's stock reserved, and delete the
    /// record. A line with no record changes nothing and tells nobody.
    Release {
        line: ReservedLine,
        last_updated_utc: Timestamp,
    },
}

/// The order line a reservation holds stock for, in one inventory: the record's key within a
/// tenant, its fields in the key's order.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ReservedLine {
    pub inventory_id: Uuid,
    pub order_id: Uuid,
    pub line_id: Uuid,
}

/// The dashboard is one page over every inventory, so every notification names the collection,
/// C#'s `CollectionResourceIds.AllInventory`, and the page reads the whole list again.
const ALL_INVENTORY: &str = "all-inventory";

/// What the dashboard's readers are told after an event changed a row.
pub(crate) fn changed_by(event_name: &'static str) -> Notification {
    Notification {
        resource_id: ALL_INVENTORY.to_owned(),
        event_name,
    }
}

/// The four events the dashboard reads, every event the Inventory records.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InventoryDashboardEvent {
    InventoryCreated(InventoryCreated),
    InventoryAdjusted(InventoryAdjusted),
    InventoryReserved(InventoryReserved),
    InventoryReleased(InventoryReleased),
}

impl ProjectedEvent for InventoryDashboardEvent {
    const EVENT_TYPES: &'static [&'static str] = &[
        InventoryCreated::EVENT_TYPE,
        InventoryAdjusted::EVENT_TYPE,
        InventoryReserved::EVENT_TYPE,
        InventoryReleased::EVENT_TYPE,
    ];

    fn current_version(event_type: &str) -> Option<u16> {
        match event_type {
            InventoryCreated::EVENT_TYPE => Some(InventoryCreated::VERSION),
            InventoryAdjusted::EVENT_TYPE => Some(InventoryAdjusted::VERSION),
            InventoryReserved::EVENT_TYPE => Some(InventoryReserved::VERSION),
            InventoryReleased::EVENT_TYPE => Some(InventoryReleased::VERSION),
            _ => None,
        }
    }

    // Read through the Inventory's own codec, so an older stored shape arrives upcast.
    fn from_event(event_type: &str, version: u16, payload: &str) -> Result<Self, CodecError> {
        Ok(
            match InventoryEvent::decode(event_type, version, payload)? {
                InventoryEvent::InventoryCreated(created) => Self::InventoryCreated(created),
                InventoryEvent::InventoryAdjusted(adjusted) => Self::InventoryAdjusted(adjusted),
                InventoryEvent::InventoryReserved(reserved) => Self::InventoryReserved(reserved),
                InventoryEvent::InventoryReleased(released) => Self::InventoryReleased(released),
            },
        )
    }

    fn event_type(&self) -> &'static str {
        match self {
            Self::InventoryCreated(_) => InventoryCreated::EVENT_TYPE,
            Self::InventoryAdjusted(_) => InventoryAdjusted::EVENT_TYPE,
            Self::InventoryReserved(_) => InventoryReserved::EVENT_TYPE,
            Self::InventoryReleased(_) => InventoryReleased::EVENT_TYPE,
        }
    }
}
