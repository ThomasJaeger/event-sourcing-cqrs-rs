//! The order-to-payment lookup: which Payment aggregate holds an order's payment. Pattern from
//! Chapter 13.
//!
//! The return workflow voids the payment of the order a returned shipment served. It reads no
//! other workflow's state, so it looks the payment up here (C# ADR 0020). The table is private to
//! that purpose: no page reads it.
//!
//! [`OrderIdToPaymentIdProjection`] maps an order when its payment is authorized, and the first
//! payment authorized for an order keeps it. [`OrderIdToPaymentIdTables`] applies the mapping in
//! memory and [`OrderIdToPaymentIdSql`] in PostgreSQL, where [`payment_for`] answers the return
//! workflow. The behavior is specified in
//! `specs/read-models/order-id-to-payment-id.scenarios.json`.

mod memory;
mod postgres;
mod projection;
mod row;

pub use memory::OrderIdToPaymentIdTables;
pub use postgres::{OrderIdToPaymentIdSql, payment_for};
pub use projection::{OrderIdToPaymentIdEvent, OrderIdToPaymentIdProjection, PaymentMapping};

/// Each tenant's orders and the payment authorized for each.
pub const ORDER_ID_TO_PAYMENT_ID: &str = "read_models.order_id_to_payment_id";
