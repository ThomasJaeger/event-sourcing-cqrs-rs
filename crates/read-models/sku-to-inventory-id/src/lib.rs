//! The SKU-to-inventory lookup: which Inventory aggregate holds each SKU. Pattern from Chapter 13.
//!
//! The order fulfillment workflow reserves each line at the inventory that holds its SKU, and the
//! return workflow restocks there. Neither reads another aggregate's state, so both look the SKU
//! up here (C# ADR 0020). The table is private to that purpose: no page reads it.
//!
//! [`SkuToInventoryIdProjection`] maps a SKU when its inventory is created, and the first
//! inventory created for a SKU keeps it. [`SkuToInventoryIdTables`] applies the mapping in memory
//! and [`SkuToInventoryIdSql`] in PostgreSQL, where [`inventory_for`] answers the workflows. The
//! behavior is specified in `specs/read-models/sku-to-inventory-id.scenarios.json`.

mod memory;
mod postgres;
mod projection;
mod row;

pub use memory::SkuToInventoryIdTables;
pub use postgres::{SkuLookupError, SkuToInventoryIdSql, inventory_for};
pub use projection::{SkuMapping, SkuToInventoryIdEvent, SkuToInventoryIdProjection};

/// Each tenant's SKUs and the inventory that holds each.
pub const SKU_TO_INVENTORY_ID: &str = "read_models.sku_to_inventory_id";
