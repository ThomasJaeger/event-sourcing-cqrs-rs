//! The questions the commerce service answers from its read models, authorized as C#'s query
//! pipeline authorizes them (C# ADR 0028). Pattern from Chapter 13.

use application::AuthorizationMode;
use customer_summary::CustomerSummaryRow;
use inventory_dashboard::InventoryDashboardRow;
use kernel::{Aggregate, BoxError, StreamId, TenantId};
use order_detail::{OrderDetailLineRow, OrderDetailRow, OrderDetailTimelineRow};
use order_list::OrderListRow;
use order_throughput::OrderThroughputRow;
use sales::Order;
use uuid::Uuid;

use crate::adapters::Adapters;
use crate::authorization::{self, Permission, Principal};
use crate::dispatch::Commerce;
use crate::history::{self, HistoryError, IncompleteHistory, MAX_HISTORY_EVENTS, OrderHistoryView};
use crate::read_models::ReadModels;

/// Who asks a query, and in which tenant: C#'s query context.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct QueryContext {
    pub actor_id: Uuid,
    pub tenant: TenantId,
    /// Only a signed-in user's query is authorized. Any other asks as an operator does and sees
    /// every order.
    pub authorization: AuthorizationMode,
}

/// A page of the order list, newest first: C#'s `ListOrders`. The page holds at most
/// [`order_list::PAGE_LIMIT`] rows, and a negative offset starts at the first.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ListOrders {
    pub offset: i32,
    pub limit: i32,
}

impl ListOrders {
    /// The query's type name, the one C# registers it under.
    pub const QUERY_TYPE: &'static str = "ListOrders";
}

/// Every SKU the tenant lists on the inventory dashboard, ordered by SKU: C#'s
/// `GetAllInventoryDashboard`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct GetAllInventoryDashboard;

impl GetAllInventoryDashboard {
    /// The query's type name, the one C# registers it under.
    pub const QUERY_TYPE: &'static str = "GetAllInventoryDashboard";
}

/// The inventory dashboard's row for one SKU, matched exactly as written: C#'s
/// `GetInventoryDashboardBySku`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GetInventoryDashboardBySku {
    pub sku: String,
}

impl GetInventoryDashboardBySku {
    /// The query's type name, the one C# registers it under.
    pub const QUERY_TYPE: &'static str = "GetInventoryDashboardBySku";
}

/// A customer's summary: their order count and lifetime value, placements less cancellations, and
/// when they last placed an order. C#'s `GetCustomerSummary`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GetCustomerSummary {
    pub customer_id: Uuid,
}

impl GetCustomerSummary {
    /// The query's type name, the one C# registers it under.
    pub const QUERY_TYPE: &'static str = "GetCustomerSummary";
}

/// The tenant's order throughput, the metrics page's chart: how many order events occurred in
/// each second, five minutes back from the last one counted. C#'s `GetOrderThroughput`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct GetOrderThroughput;

impl GetOrderThroughput {
    /// The query's type name, the one C# registers it under.
    pub const QUERY_TYPE: &'static str = "GetOrderThroughput";
}

/// An order's detail: its header, its lines and its timeline. C#'s `GetOrderDetail`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GetOrderDetail {
    pub order_id: Uuid,
}

impl GetOrderDetail {
    /// The query's type name, the one C# registers it under.
    pub const QUERY_TYPE: &'static str = "GetOrderDetail";
}

/// An order's history: each event its stream records, with the order as it stood after it.
/// C#'s `GetOrderHistory`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GetOrderHistory {
    pub order_id: Uuid,
}

impl GetOrderHistory {
    /// The query's type name, the one C# registers it under.
    pub const QUERY_TYPE: &'static str = "GetOrderHistory";
}

/// An order's detail as C#'s `OrderDetailView` composes it from the three reads. A timeline
/// entry's payload stays the stored JSON text; a reader that shows only the event's type and
/// time never parses it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrderDetailView {
    pub header: OrderDetailRow,
    pub lines: Vec<OrderDetailLineRow>,
    pub timeline: Vec<OrderDetailTimelineRow>,
}

/// Why a query was not answered.
#[derive(Debug, thiserror::Error)]
pub enum QueryError {
    /// None of the principal's roles grants the permission the query requires. The message is
    /// C#'s.
    #[error("{message}")]
    Unauthorized { message: String },
    /// The order's stream holds more events than a history rebuilds. The message is C#'s.
    #[error(
        "This order has more than {MAX_HISTORY_EVENTS} events. Use the event tools to inspect its \
         history."
    )]
    HistoryTooLong,
    /// The order's stream holds something its history cannot be rebuilt from. The message is
    /// C#'s; the source says what, for the operator who inspects the stream.
    #[error(
        "The recorded order history could not be reconstructed. Use the event tools to inspect it."
    )]
    HistoryIncomplete {
        /// The order's stream, which the event tools inspect.
        stream: StreamId,
        #[source]
        source: IncompleteHistory,
    },
    /// The roles, the read model or the event store could not be read.
    #[error("the query could not be answered")]
    Failed(#[source] BoxError),
}

impl<A: Adapters> Commerce<A> {
    /// A page of the tenant's orders, newest first. A signed-in user who cannot view customers
    /// sees only their own orders. The page is read first and filtered after, as C# filters it,
    /// so such a user can be handed a short page.
    pub async fn list_orders(
        &self,
        query: ListOrders,
        context: &QueryContext,
    ) -> Result<Vec<OrderListRow>, QueryError> {
        let read_models = self.adapters().read_models();
        let principal = authorize_query(context, read_models, ListOrders::QUERY_TYPE).await?;
        let page = read_models
            .order_page(context.tenant, query.offset, query.limit)
            .await
            .map_err(QueryError::Failed)?;
        Ok(match principal.limited_to_customer() {
            Some(customer) => page
                .into_iter()
                .filter(|row| row.customer_id == customer)
                .collect(),
            None => page,
        })
    }

    /// Every SKU the tenant lists on the inventory dashboard. Inventory belongs to no customer,
    /// so the permission is the whole check, as in C#.
    pub async fn get_all_inventory_dashboard(
        &self,
        _query: GetAllInventoryDashboard,
        context: &QueryContext,
    ) -> Result<Vec<InventoryDashboardRow>, QueryError> {
        let read_models = self.adapters().read_models();
        authorize_query(context, read_models, GetAllInventoryDashboard::QUERY_TYPE).await?;
        read_models
            .dashboard_rows(context.tenant)
            .await
            .map_err(QueryError::Failed)
    }

    /// The dashboard row for one SKU, or `None` when the tenant lists no such SKU.
    pub async fn get_inventory_dashboard_by_sku(
        &self,
        query: &GetInventoryDashboardBySku,
        context: &QueryContext,
    ) -> Result<Option<InventoryDashboardRow>, QueryError> {
        let read_models = self.adapters().read_models();
        authorize_query(context, read_models, GetInventoryDashboardBySku::QUERY_TYPE).await?;
        read_models
            .dashboard_row_for(context.tenant, &query.sku)
            .await
            .map_err(QueryError::Failed)
    }

    /// A customer's summary, or `None` when the tenant has seen no placement of theirs. Only a
    /// principal who may view customers asks, so the permission is the whole check, as in C#: a
    /// customer cannot read their own summary.
    pub async fn get_customer_summary(
        &self,
        query: GetCustomerSummary,
        context: &QueryContext,
    ) -> Result<Option<CustomerSummaryRow>, QueryError> {
        let read_models = self.adapters().read_models();
        authorize_query(context, read_models, GetCustomerSummary::QUERY_TYPE).await?;
        read_models
            .summary_for(context.tenant, query.customer_id)
            .await
            .map_err(QueryError::Failed)
    }

    /// An order's detail, or `None` when the tenant holds no header for the order. A signed-in
    /// user who cannot view customers is answered `None` for another customer's order too, so
    /// the answer does not tell them it exists. The header is read first and the owner checked
    /// against it before the lines and the timeline are read, as C# reads them.
    pub async fn get_order_detail(
        &self,
        query: GetOrderDetail,
        context: &QueryContext,
    ) -> Result<Option<OrderDetailView>, QueryError> {
        let read_models = self.adapters().read_models();
        let principal = authorize_query(context, read_models, GetOrderDetail::QUERY_TYPE).await?;
        let header = read_models
            .order_header(context.tenant, query.order_id)
            .await
            .map_err(QueryError::Failed)?;
        let Some(header) = header else {
            return Ok(None);
        };
        if principal
            .limited_to_customer()
            .is_some_and(|customer| customer != header.customer_id)
        {
            return Ok(None);
        }
        let lines = read_models
            .order_lines(context.tenant, query.order_id)
            .await
            .map_err(QueryError::Failed)?;
        let timeline = read_models
            .order_timeline(context.tenant, query.order_id)
            .await
            .map_err(QueryError::Failed)?;
        Ok(Some(OrderDetailView {
            header,
            lines,
            timeline,
        }))
    }

    /// An order's history, or `None` when the tenant holds no such order. A signed-in user who
    /// cannot view customers is answered `None` for another customer's order too, and the
    /// owner is read before the rest of the stream, so a stranger cannot tell a broken or
    /// oversized history from a missing order. A signed-in user who may open the admin console
    /// is also given the order's stream, for its event tools. C#'s `GetOrderHistoryHandler`.
    pub async fn get_order_history(
        &self,
        query: GetOrderHistory,
        context: &QueryContext,
    ) -> Result<Option<OrderHistoryView>, QueryError> {
        let principal = authorize_query(
            context,
            self.adapters().read_models(),
            GetOrderHistory::QUERY_TYPE,
        )
        .await?;
        let steps = history::read(
            self.adapters().store(),
            context.tenant,
            query.order_id,
            principal.limited_to_customer(),
        )
        .await
        .map_err(|error| match error {
            HistoryError::TooLong => QueryError::HistoryTooLong,
            HistoryError::Incomplete(source) => QueryError::HistoryIncomplete {
                stream: StreamId::new(Order::STREAM_PREFIX, context.tenant, query.order_id),
                source,
            },
            HistoryError::Storage(error) => QueryError::Failed(Box::new(error)),
        })?;
        let Some(steps) = steps else {
            return Ok(None);
        };
        let inspects = matches!(principal, Principal::User { .. })
            && principal.holds(Permission::AccessAdminConsole);
        Ok(Some(OrderHistoryView {
            order_id: query.order_id,
            steps,
            inspection_stream_id: inspects
                .then(|| StreamId::new(Order::STREAM_PREFIX, context.tenant, query.order_id)),
        }))
    }

    /// The tenant's per-second counts of order events, in the order of their seconds. The counts
    /// belong to no customer, so the permission is the whole check, as in C#.
    pub async fn get_order_throughput(
        &self,
        _query: GetOrderThroughput,
        context: &QueryContext,
    ) -> Result<Vec<OrderThroughputRow>, QueryError> {
        let read_models = self.adapters().read_models();
        authorize_query(context, read_models, GetOrderThroughput::QUERY_TYPE).await?;
        read_models
            .throughput_buckets(context.tenant)
            .await
            .map_err(QueryError::Failed)
    }
}

// C#'s AuthorizationQueryBehavior: a signed-in user's query needs the permission; any other is
// let through.
async fn authorize_query<R: ReadModels>(
    context: &QueryContext,
    read_models: &R,
    query_type: &str,
) -> Result<Principal, QueryError> {
    let principal = Principal::of(context.authorization, context.actor_id, read_models)
        .await
        .map_err(QueryError::Failed)?;
    let permission = authorization::required_for_query(query_type).ok_or_else(|| {
        QueryError::Failed(
            format!("the query {query_type} declares no permission to authorize it by").into(),
        )
    })?;
    match &principal {
        Principal::User { roles, .. } if !authorization::is_authorized(roles, permission) => {
            Err(QueryError::Unauthorized {
                message: authorization::query_refusal(query_type, permission),
            })
        }
        _ => Ok(principal),
    }
}
