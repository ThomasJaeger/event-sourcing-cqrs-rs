//! The order detail: everything one order's page shows, its header, its lines and a timeline of
//! every event recorded about it. Pattern from Chapter 13.
//!
//! The header keeps the order's last status and the instant it reached each one, its total once
//! it is placed, and its shipping address once one is set. The lines are the order's current
//! lines. The timeline holds one entry per event, from the order and from its shipment and its
//! payment, with the event as the codec writes it today, so a page can show what happened in the
//! order it happened.
//!
//! Most events name their order. A shipment's dispatch, delivery and return name only the
//! shipment, and a payment's capture, refund and void name only the payment, so the projection
//! keeps two private records, written when a shipment is scheduled and when a payment is
//! authorized, to find their order. An event whose record is missing changes nothing.
//!
//! [`OrderDetailProjection`] decides the change each event makes. [`OrderDetailTables`] applies
//! it in memory and [`OrderDetailSql`] in PostgreSQL, with the C# statements' semantics over the
//! shared schema. [`header`], [`lines`] and [`timeline`] read an order from PostgreSQL as C#'s
//! store reads it, and the tables' methods of the same names read it in memory. The behavior is
//! specified in `specs/read-models/order-detail.scenarios.json`, which `tests/specification.rs`
//! runs in memory and `tests/postgres.rs` against PostgreSQL 16.

mod memory;
mod postgres;
mod projection;
mod query;
mod row;

pub use memory::OrderDetailTables;
pub use postgres::OrderDetailSql;
pub use projection::{
    Milestone, OrderDetailChange, OrderDetailEvent, OrderDetailProjection, OrderRef, TimelineEntry,
    Write,
};
pub use query::{
    OrderDetailLineRow, OrderDetailReadError, OrderDetailRow, OrderDetailTimelineRow, header,
    lines, timeline,
};

/// One row per order: its status, the instant it reached each one, its total and its address.
pub const ORDER_DETAIL: &str = "read_models.order_detail";

/// One row per line an order holds now.
pub const ORDER_DETAIL_LINES: &str = "read_models.order_detail_lines";

/// One row per event recorded about an order, keyed by the order and the event's position.
pub const ORDER_DETAIL_TIMELINE: &str = "read_models.order_detail_timeline";

/// The projection's private record of which order each shipment serves.
pub const ORDER_DETAIL_SHIPMENTS: &str = "read_models.order_detail_shipments";

/// The projection's private record of which order each payment pays for.
pub const ORDER_DETAIL_PAYMENTS: &str = "read_models.order_detail_payments";
