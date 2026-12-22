//! The order throughput meter: how many order events each tenant recorded in each second, over
//! the last five minutes, for the operations metrics page. Pattern from Chapter 13.
//!
//! Every event an order records counts one into its tenant's bucket for the whole second it
//! occurred in. The second comes from the event's own time, not the clock's, so a replay counts
//! each event where the original run did. Each count prunes the tenant's buckets more than five
//! minutes older than its own second, which bounds what a tenant keeps, and tells the metrics
//! page to read the buckets again.
//!
//! [`OrderThroughputProjection`] decides the change each event makes.
//! [`OrderThroughputTables`] applies it in memory and [`OrderThroughputSql`] in PostgreSQL, with
//! the C# statements' semantics over the shared schema. [`buckets`] reads a tenant's buckets from
//! PostgreSQL as C#'s query reads them, and the tables' method of the same name reads them in
//! memory. The behavior is specified in `specs/read-models/order-throughput.scenarios.json`,
//! which `tests/specification.rs` runs in memory and `tests/postgres.rs` against PostgreSQL 16.

mod memory;
mod postgres;
mod projection;
mod query;
mod row;

pub use memory::OrderThroughputTables;
pub use postgres::OrderThroughputSql;
pub use projection::{
    OrderThroughputChange, OrderThroughputEvent, OrderThroughputProjection, RETENTION_WINDOW,
};
pub use query::{OrderThroughputRow, buckets};

/// One row per tenant and second that order events occurred in, pruned back to five minutes
/// before each newly counted event.
pub const ORDER_THROUGHPUT: &str = "read_models.order_throughput";

/// The resource the metrics page subscribes to: a tenant's whole throughput, not one order.
pub const ORDER_THROUGHPUT_METRICS: &str = "order-throughput-metrics";
