//! The inventory dashboard: one row per SKU with its stock on hand and the stock its reservations
//! hold, for the page support and administrators watch stock on. Pattern from Chapter 13.
//!
//! Creating an inventory lists its SKU. An adjustment moves the stock on hand by its signed delta,
//! and a reservation adds its quantity to the stock reserved. A release names its line but not
//! the quantity (C# ADR 0020), so the read model also records each line's reservation and gives
//! back what that record holds.
//!
//! [`InventoryDashboardProjection`] decides the change each event makes.
//! [`InventoryDashboardTables`] applies it in memory and [`InventoryDashboardSql`] in PostgreSQL,
//! with the C# statements' semantics over the shared schema. [`all`] and [`by_sku`] read a
//! tenant's rows from PostgreSQL as C#'s queries read them, and the tables' methods of the same
//! names read them in memory. The behavior is specified in
//! `specs/read-models/inventory-dashboard.scenarios.json`, which `tests/specification.rs` runs in
//! memory and `tests/postgres.rs` against PostgreSQL 16.

mod memory;
mod postgres;
mod projection;
mod query;
mod row;

pub use memory::InventoryDashboardTables;
pub use postgres::InventoryDashboardSql;
pub use projection::{
    InventoryDashboardChange, InventoryDashboardEvent, InventoryDashboardProjection, ReservedLine,
};
pub use query::{InventoryDashboardRow, all, by_sku};

/// One row per SKU a tenant lists.
pub const INVENTORY_DASHBOARD: &str = "read_models.inventory_dashboard";

/// Each line's reservation, so its release can give back what the line reserved.
pub const INVENTORY_RESERVATIONS: &str = "read_models.inventory_reservations";
