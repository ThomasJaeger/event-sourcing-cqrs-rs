//! The customer summary: each customer's order count, lifetime value and last order, for the
//! support view of a customer. Pattern from Chapter 13.
//!
//! A placement counts its order and adds its total to the customer's lifetime value. A
//! cancellation names the order alone, so the read model also records each placed order's
//! customer and total, privately, and nets a cancelled order out through its record (C# ADR
//! 0019). The last order's time never moves back, not even when that order is cancelled.
//!
//! [`CustomerSummaryProjection`] decides the change each event makes.
//! [`CustomerSummaryTables`] applies it in memory and [`CustomerSummarySql`] in PostgreSQL, with
//! the C# statements' semantics over the shared schema. [`summary_for`] reads a customer's summary
//! from PostgreSQL as C#'s query reads it, and the tables' method of the same name reads it in
//! memory. The behavior is specified in `specs/read-models/customer-summary.scenarios.json`,
//! which `tests/specification.rs` runs in memory and `tests/postgres.rs` against PostgreSQL 16.

mod memory;
mod postgres;
mod projection;
mod query;
mod row;

pub use memory::CustomerSummaryTables;
pub use postgres::CustomerSummarySql;
pub use projection::{
    CustomerSummaryChange, CustomerSummaryEvent, CustomerSummaryProjection, Placement,
};
pub use query::{CustomerSummaryError, CustomerSummaryRow, summary_for};

/// One row per customer a tenant has seen place an order.
pub const CUSTOMER_SUMMARY: &str = "read_models.customer_summary";

/// Each placed order's customer and total, so its cancellation can be netted out.
pub const CUSTOMER_SUMMARY_ORDERS: &str = "read_models.customer_summary_orders";
