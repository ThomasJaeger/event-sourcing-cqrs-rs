//! The order list: one row per placed order, for the page that lists a customer's orders.
//! Pattern from Chapter 13.
//!
//! The row is inserted when the order is placed and updated when it ships, is cancelled,
//! completes or comes back. A return names only its shipment, so the read model also records
//! which order each scheduled shipment serves and finds the order through it (C# ADR 0020).
//!
//! [`OrderListProjection`] decides the change each event makes. [`OrderListTables`] applies it in
//! memory and [`OrderListSql`] in PostgreSQL, with the C# statements' semantics over the shared
//! schema. [`page`] reads a tenant's orders a page at a time, newest first, as the API lists
//! them, and [`OrderListTables::page`] reads the same page in memory. The behavior is specified in `specs/read-models/order-list.scenarios.json`, which
//! `tests/specification.rs` runs in memory and `tests/postgres.rs` against PostgreSQL 16.

mod memory;
mod page;
mod postgres;
mod projection;
mod row;

pub use memory::OrderListTables;
pub use page::{OrderListRow, OrderPageError, PAGE_LIMIT, page};
pub use postgres::OrderListSql;
pub use projection::{
    ListedOrder, Milestone, OrderListChange, OrderListEvent, OrderListProjection,
};

/// The orders, one row per order a tenant placed.
pub const ORDER_LIST: &str = "read_models.order_list";

/// Which order each scheduled shipment serves, so a return can find its order.
pub const ORDER_LIST_SHIPMENTS: &str = "read_models.order_list_shipments";
