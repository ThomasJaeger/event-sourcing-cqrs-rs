//! The read models the commerce service projects into, and the lookups its workflows ask of them.
//! Pattern from Chapter 13.

use std::collections::BTreeSet;
use std::future::Future;

use access::Role;
use current_roles::{CurrentRolesProjection, CurrentRolesTables};
use customer_summary::{CustomerSummaryProjection, CustomerSummaryRow, CustomerSummaryTables};
use inventory_dashboard::{
    InventoryDashboardProjection, InventoryDashboardRow, InventoryDashboardTables,
};
use kernel::{BoxError, TenantId};
use order_detail::{
    OrderDetailLineRow, OrderDetailProjection, OrderDetailRow, OrderDetailTables,
    OrderDetailTimelineRow,
};
use order_id_to_payment_id::{OrderIdToPaymentIdProjection, OrderIdToPaymentIdTables};
use order_list::{OrderListProjection, OrderListRow, OrderListTables};
use order_throughput::{OrderThroughputProjection, OrderThroughputRow, OrderThroughputTables};
use projection::{InMemoryProjectionStore, ProjectionStore};
use sku_to_inventory_id::{SkuToInventoryIdProjection, SkuToInventoryIdTables};
use uuid::Uuid;

/// Where each of the service's projections writes, how its workflows read the two lookup tables
/// kept for them (C# ADR 0020), and how its queries read the rest. A host builds the PostgreSQL
/// set; tests and demos build [`InMemoryReadModels`].
pub trait ReadModels: Send + Sync + 'static {
    type OrderList: ProjectionStore<OrderListProjection>;
    type SkuLookup: ProjectionStore<SkuToInventoryIdProjection>;
    type PaymentLookup: ProjectionStore<OrderIdToPaymentIdProjection>;
    type CurrentRoles: ProjectionStore<CurrentRolesProjection>;
    type InventoryDashboard: ProjectionStore<InventoryDashboardProjection>;
    type CustomerSummary: ProjectionStore<CustomerSummaryProjection>;
    type OrderThroughput: ProjectionStore<OrderThroughputProjection>;
    type OrderDetail: ProjectionStore<OrderDetailProjection>;

    fn order_list(&self) -> &Self::OrderList;
    fn sku_lookup(&self) -> &Self::SkuLookup;
    fn payment_lookup(&self) -> &Self::PaymentLookup;
    fn current_roles(&self) -> &Self::CurrentRoles;
    fn inventory_dashboard(&self) -> &Self::InventoryDashboard;
    fn customer_summary(&self) -> &Self::CustomerSummary;
    fn order_throughput(&self) -> &Self::OrderThroughput;
    fn order_detail(&self) -> &Self::OrderDetail;

    /// The inventory that holds a SKU in a tenant. A blank SKU is a defect in the caller and
    /// fails, as the C# lookup throws for one.
    fn inventory_for(
        &self,
        tenant: TenantId,
        sku: &str,
    ) -> impl Future<Output = Result<Option<Uuid>, BoxError>> + Send;

    /// The payment authorized for an order in a tenant.
    fn payment_for(
        &self,
        tenant: TenantId,
        order_id: Uuid,
    ) -> impl Future<Output = Result<Option<Uuid>, BoxError>> + Send;

    /// A page of a tenant's orders, newest first, with C#'s clamp on its size.
    fn order_page(
        &self,
        tenant: TenantId,
        offset: i32,
        limit: i32,
    ) -> impl Future<Output = Result<Vec<OrderListRow>, BoxError>> + Send;

    /// Every SKU a tenant lists on the inventory dashboard, ordered by SKU. PostgreSQL orders
    /// them under the database's collation, as C# does; memory orders them by byte.
    fn dashboard_rows(
        &self,
        tenant: TenantId,
    ) -> impl Future<Output = Result<Vec<InventoryDashboardRow>, BoxError>> + Send;

    /// The dashboard row that lists a SKU in a tenant, the SKU matched exactly as written.
    fn dashboard_row_for(
        &self,
        tenant: TenantId,
        sku: &str,
    ) -> impl Future<Output = Result<Option<InventoryDashboardRow>, BoxError>> + Send;

    /// A customer's summary in a tenant, or `None` for a customer whose placement the tenant has
    /// not seen.
    fn summary_for(
        &self,
        tenant: TenantId,
        customer_id: Uuid,
    ) -> impl Future<Output = Result<Option<CustomerSummaryRow>, BoxError>> + Send;

    /// A tenant's order throughput: each second with an order event, five minutes back from the
    /// last event counted, in the order of the seconds.
    fn throughput_buckets(
        &self,
        tenant: TenantId,
    ) -> impl Future<Output = Result<Vec<OrderThroughputRow>, BoxError>> + Send;

    /// An order's header in a tenant, or `None` when the tenant holds none.
    fn order_header(
        &self,
        tenant: TenantId,
        order_id: Uuid,
    ) -> impl Future<Output = Result<Option<OrderDetailRow>, BoxError>> + Send;

    /// An order's lines in a tenant, by line id.
    fn order_lines(
        &self,
        tenant: TenantId,
        order_id: Uuid,
    ) -> impl Future<Output = Result<Vec<OrderDetailLineRow>, BoxError>> + Send;

    /// An order's timeline in a tenant, in the order its events were recorded.
    fn order_timeline(
        &self,
        tenant: TenantId,
        order_id: Uuid,
    ) -> impl Future<Output = Result<Vec<OrderDetailTimelineRow>, BoxError>> + Send;

    /// The roles a user holds now, in every tenant. A user with no role holds an empty set. A
    /// stored role this edition does not define fails, rather than quietly narrow what the user
    /// may do.
    fn roles_for(
        &self,
        user_id: Uuid,
    ) -> impl Future<Output = Result<BTreeSet<Role>, BoxError>> + Send;
}

/// Every read model in memory.
#[derive(Debug, Default)]
pub struct InMemoryReadModels {
    pub order_list: InMemoryProjectionStore<OrderListProjection, OrderListTables>,
    pub sku_lookup: InMemoryProjectionStore<SkuToInventoryIdProjection, SkuToInventoryIdTables>,
    pub payment_lookup:
        InMemoryProjectionStore<OrderIdToPaymentIdProjection, OrderIdToPaymentIdTables>,
    pub current_roles: InMemoryProjectionStore<CurrentRolesProjection, CurrentRolesTables>,
    pub inventory_dashboard:
        InMemoryProjectionStore<InventoryDashboardProjection, InventoryDashboardTables>,
    pub customer_summary: InMemoryProjectionStore<CustomerSummaryProjection, CustomerSummaryTables>,
    pub order_throughput: InMemoryProjectionStore<OrderThroughputProjection, OrderThroughputTables>,
    pub order_detail: InMemoryProjectionStore<OrderDetailProjection, OrderDetailTables>,
}

impl ReadModels for InMemoryReadModels {
    type OrderList = InMemoryProjectionStore<OrderListProjection, OrderListTables>;
    type SkuLookup = InMemoryProjectionStore<SkuToInventoryIdProjection, SkuToInventoryIdTables>;
    type PaymentLookup =
        InMemoryProjectionStore<OrderIdToPaymentIdProjection, OrderIdToPaymentIdTables>;
    type CurrentRoles = InMemoryProjectionStore<CurrentRolesProjection, CurrentRolesTables>;
    type InventoryDashboard =
        InMemoryProjectionStore<InventoryDashboardProjection, InventoryDashboardTables>;
    type CustomerSummary =
        InMemoryProjectionStore<CustomerSummaryProjection, CustomerSummaryTables>;
    type OrderThroughput =
        InMemoryProjectionStore<OrderThroughputProjection, OrderThroughputTables>;
    type OrderDetail = InMemoryProjectionStore<OrderDetailProjection, OrderDetailTables>;

    fn order_list(&self) -> &Self::OrderList {
        &self.order_list
    }

    fn sku_lookup(&self) -> &Self::SkuLookup {
        &self.sku_lookup
    }

    fn payment_lookup(&self) -> &Self::PaymentLookup {
        &self.payment_lookup
    }

    fn current_roles(&self) -> &Self::CurrentRoles {
        &self.current_roles
    }

    fn inventory_dashboard(&self) -> &Self::InventoryDashboard {
        &self.inventory_dashboard
    }

    fn customer_summary(&self) -> &Self::CustomerSummary {
        &self.customer_summary
    }

    fn order_throughput(&self) -> &Self::OrderThroughput {
        &self.order_throughput
    }

    fn order_detail(&self) -> &Self::OrderDetail {
        &self.order_detail
    }

    async fn inventory_for(&self, tenant: TenantId, sku: &str) -> Result<Option<Uuid>, BoxError> {
        Ok(self
            .sku_lookup
            .read(|tables| tables.inventory_for(tenant, sku))??)
    }

    async fn payment_for(
        &self,
        tenant: TenantId,
        order_id: Uuid,
    ) -> Result<Option<Uuid>, BoxError> {
        Ok(self
            .payment_lookup
            .read(|tables| tables.payment_for(tenant, order_id))?)
    }

    async fn order_page(
        &self,
        tenant: TenantId,
        offset: i32,
        limit: i32,
    ) -> Result<Vec<OrderListRow>, BoxError> {
        Ok(self
            .order_list
            .read(|tables| tables.page(tenant, offset, limit))?)
    }

    async fn dashboard_rows(
        &self,
        tenant: TenantId,
    ) -> Result<Vec<InventoryDashboardRow>, BoxError> {
        Ok(self.inventory_dashboard.read(|tables| tables.all(tenant))?)
    }

    async fn dashboard_row_for(
        &self,
        tenant: TenantId,
        sku: &str,
    ) -> Result<Option<InventoryDashboardRow>, BoxError> {
        Ok(self
            .inventory_dashboard
            .read(|tables| tables.by_sku(tenant, sku))?)
    }

    async fn summary_for(
        &self,
        tenant: TenantId,
        customer_id: Uuid,
    ) -> Result<Option<CustomerSummaryRow>, BoxError> {
        Ok(self
            .customer_summary
            .read(|tables| tables.summary_for(tenant, customer_id))?)
    }

    async fn throughput_buckets(
        &self,
        tenant: TenantId,
    ) -> Result<Vec<OrderThroughputRow>, BoxError> {
        Ok(self
            .order_throughput
            .read(|tables| tables.buckets(tenant))?)
    }

    async fn order_header(
        &self,
        tenant: TenantId,
        order_id: Uuid,
    ) -> Result<Option<OrderDetailRow>, BoxError> {
        Ok(self
            .order_detail
            .read(|tables| tables.header(tenant, order_id))?)
    }

    async fn order_lines(
        &self,
        tenant: TenantId,
        order_id: Uuid,
    ) -> Result<Vec<OrderDetailLineRow>, BoxError> {
        Ok(self
            .order_detail
            .read(|tables| tables.lines(tenant, order_id))?)
    }

    async fn order_timeline(
        &self,
        tenant: TenantId,
        order_id: Uuid,
    ) -> Result<Vec<OrderDetailTimelineRow>, BoxError> {
        Ok(self
            .order_detail
            .read(|tables| tables.timeline(tenant, order_id))?)
    }

    async fn roles_for(&self, user_id: Uuid) -> Result<BTreeSet<Role>, BoxError> {
        Ok(self
            .current_roles
            .read(|tables| tables.roles_for(user_id))?)
    }
}
