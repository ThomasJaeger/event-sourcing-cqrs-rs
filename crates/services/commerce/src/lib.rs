//! The commerce vertical's service: what sits above its aggregates (ADR 0008).
//!
//! Each aggregate decides alone what it can decide alone. What needs more than one aggregate
//! lives here, where C# keeps it in its command handlers and pipeline behaviors: the lock every
//! step of an order's workflow runs under, the refusal to continue a cancelled order, the quiet
//! answer to a workflow cancelling an order twice, the refusal to cancel an order whose shipment
//! has left, one inventory per SKU, and who may send each command.
//!
//! [`CommerceCommand`] is the vertical's catalog. It reads any command by its wire name and stored
//! form and routes it to the aggregate that decides it. [`Commerce::dispatch`] carries it out
//! through the platform's command handler, with the rules around the decision.
//!
//! [`Commerce::list_orders`] answers a page of the order list,
//! [`Commerce::get_all_inventory_dashboard`] and [`Commerce::get_inventory_dashboard_by_sku`] the
//! inventory dashboard, [`Commerce::get_customer_summary`] a customer's summary,
//! [`Commerce::get_order_throughput`] the order throughput meter, [`Commerce::get_order_detail`]
//! an order's detail, and [`Commerce::get_order_history`] an order's history, rebuilt from its
//! stream, each authorized as C# authorizes it. [`Commerce::authorize_subscription`] decides
//! whether a user may follow a resource's changes, as a read of the resource is authorized.
//!
//! [`InMemoryAdapters`] runs the service in tests and demos, [`PostgresAdapters`] runs it on one
//! PostgreSQL database with the schema the C# hosts share, [`SqlServerAdapters`] runs it on the two
//! databases a C# host on SQL Server uses, and [`SeparateLogAdapters`] runs it on PostgreSQL with
//! the events in a store of their own, as a C# host on KurrentDB does.

mod adapters;
mod authorization;
mod catalog;
mod delivery;
mod dispatch;
mod history;
mod order_lock;
mod port;
mod postgres;
mod queries;
mod read_models;
mod rules;
mod separate_log;
mod skus;
mod sqlserver;
mod subscriptions;

pub use adapters::{Adapters, InMemoryAdapters};
pub use authorization::{
    Permission, granted_by, is_authorized, required_for_command, required_for_query,
};
pub use catalog::CommerceCommand;
pub use customer_summary::CustomerSummaryRow;
pub use delivery::DeliveryError;
pub use dispatch::{Commerce, DispatchError};
pub use history::{
    IncompleteHistory, MAX_HISTORY_EVENTS, OrderHistoryStep, OrderHistoryView, OrderSnapshot,
    OrderSnapshotLine,
};
pub use inventory_dashboard::InventoryDashboardRow;
pub use order_detail::{OrderDetailLineRow, OrderDetailRow, OrderDetailTimelineRow};
pub use order_list::{OrderListRow, PAGE_LIMIT};
pub use order_lock::OrderLock;
pub use order_throughput::OrderThroughputRow;
pub use postgres::{
    AnotherStore, ConflictingHistory, HistoricLog, PostgresAdapters, PostgresReadModels,
    PostgresSkuRegistry, SameDatabase,
};
pub use queries::{
    GetAllInventoryDashboard, GetCustomerSummary, GetInventoryDashboardBySku, GetOrderDetail,
    GetOrderHistory, GetOrderThroughput, ListOrders, OrderDetailView, QueryContext, QueryError,
};
pub use read_models::{InMemoryReadModels, ReadModels};
pub use separate_log::SeparateLogAdapters;
pub use skus::{InMemorySkuRegistry, SkuClaim, SkuRegistry, SkuRegistryError};
pub use sqlserver::SqlServerAdapters;
pub use subscriptions::{AuthorizeSubscription, SubscriptionDecision, SubscriptionResource};
