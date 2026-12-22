//! Which change each event makes to the SKU lookup.

use fulfillment::{InventoryCreated, InventoryEvent};
use kernel::{CodecError, EventCodec, EventPayload};
use projection::{Delivery, ProjectedEvent, Projection};
use uuid::Uuid;

/// The SKU lookup's projection. Its name is the C# projection's, so the two editions share one
/// checkpoint over one table.
#[derive(Debug)]
pub struct SkuToInventoryIdProjection;

impl Projection for SkuToInventoryIdProjection {
    const NAME: &'static str = "sku-to-inventory-id";

    type Event = SkuToInventoryIdEvent;
    type Change = SkuMapping;

    fn project(event: SkuToInventoryIdEvent, _delivery: &Delivery) -> SkuMapping {
        match event {
            SkuToInventoryIdEvent::InventoryCreated(created) => SkuMapping {
                sku: created.sku,
                inventory_id: created.inventory_id,
            },
        }
    }
}

/// Map a SKU to the inventory created for it. A SKU the tenant already maps keeps its first
/// inventory. The SKU is the key exactly as written: case and surrounding spaces count.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SkuMapping {
    pub sku: String,
    pub inventory_id: Uuid,
}

/// The one event the lookup reads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SkuToInventoryIdEvent {
    InventoryCreated(InventoryCreated),
}

impl ProjectedEvent for SkuToInventoryIdEvent {
    const EVENT_TYPES: &'static [&'static str] = &[InventoryCreated::EVENT_TYPE];

    fn current_version(event_type: &str) -> Option<u16> {
        match event_type {
            InventoryCreated::EVENT_TYPE => Some(InventoryCreated::VERSION),
            _ => None,
        }
    }

    // Read through the Inventory's own codec, so an older stored shape arrives upcast.
    fn from_event(event_type: &str, version: u16, payload: &str) -> Result<Self, CodecError> {
        match InventoryEvent::decode(event_type, version, payload)? {
            InventoryEvent::InventoryCreated(created) => Ok(Self::InventoryCreated(created)),
            other => Err(CodecError::UnknownEventType {
                event_type: other.event_type().to_owned(),
            }),
        }
    }

    fn event_type(&self) -> &'static str {
        match self {
            Self::InventoryCreated(_) => InventoryCreated::EVENT_TYPE,
        }
    }
}
