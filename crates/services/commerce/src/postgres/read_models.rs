//! The service's read models in PostgreSQL, on the shared `read_models` schema. Pattern from
//! Chapter 13.

use std::collections::BTreeSet;

use access::Role;
use current_roles::{CurrentRolesProjection, CurrentRolesSql};
use customer_summary::{CustomerSummaryProjection, CustomerSummaryRow, CustomerSummarySql};
use inventory_dashboard::{
    InventoryDashboardProjection, InventoryDashboardRow, InventoryDashboardSql,
};
use kernel::{BoxError, TenantId};
use order_detail::{
    OrderDetailLineRow, OrderDetailProjection, OrderDetailRow, OrderDetailSql,
    OrderDetailTimelineRow,
};
use order_id_to_payment_id::{OrderIdToPaymentIdProjection, OrderIdToPaymentIdSql};
use order_list::{OrderListProjection, OrderListRow, OrderListSql};
use order_throughput::{OrderThroughputProjection, OrderThroughputRow, OrderThroughputSql};
use projection_postgres::PostgresProjectionStore;
use sku_to_inventory_id::{SkuToInventoryIdProjection, SkuToInventoryIdSql};
use sqlx::postgres::PgPool;
use uuid::Uuid;

use crate::read_models::ReadModels;

/// Every read model in PostgreSQL. Each projection writes its tables and its checkpoint in one
/// transaction, under the C# projection's name, so a C# host sharing the database reads the same
/// rows and finds the same checkpoints.
#[derive(Clone, Debug)]
pub struct PostgresReadModels {
    pool: PgPool,
    order_list: PostgresProjectionStore<OrderListProjection, OrderListSql>,
    sku_lookup: PostgresProjectionStore<SkuToInventoryIdProjection, SkuToInventoryIdSql>,
    payment_lookup: PostgresProjectionStore<OrderIdToPaymentIdProjection, OrderIdToPaymentIdSql>,
    current_roles: PostgresProjectionStore<CurrentRolesProjection, CurrentRolesSql>,
    inventory_dashboard:
        PostgresProjectionStore<InventoryDashboardProjection, InventoryDashboardSql>,
    customer_summary: PostgresProjectionStore<CustomerSummaryProjection, CustomerSummarySql>,
    order_throughput: PostgresProjectionStore<OrderThroughputProjection, OrderThroughputSql>,
    order_detail: PostgresProjectionStore<OrderDetailProjection, OrderDetailSql>,
}

impl PostgresReadModels {
    pub fn new(pool: PgPool) -> Self {
        Self {
            order_list: PostgresProjectionStore::new(pool.clone()),
            sku_lookup: PostgresProjectionStore::new(pool.clone()),
            payment_lookup: PostgresProjectionStore::new(pool.clone()),
            current_roles: PostgresProjectionStore::new(pool.clone()),
            inventory_dashboard: PostgresProjectionStore::new(pool.clone()),
            customer_summary: PostgresProjectionStore::new(pool.clone()),
            order_throughput: PostgresProjectionStore::new(pool.clone()),
            order_detail: PostgresProjectionStore::new(pool.clone()),
            pool,
        }
    }
}

impl ReadModels for PostgresReadModels {
    type OrderList = PostgresProjectionStore<OrderListProjection, OrderListSql>;
    type SkuLookup = PostgresProjectionStore<SkuToInventoryIdProjection, SkuToInventoryIdSql>;
    type PaymentLookup =
        PostgresProjectionStore<OrderIdToPaymentIdProjection, OrderIdToPaymentIdSql>;
    type CurrentRoles = PostgresProjectionStore<CurrentRolesProjection, CurrentRolesSql>;
    type InventoryDashboard =
        PostgresProjectionStore<InventoryDashboardProjection, InventoryDashboardSql>;
    type CustomerSummary = PostgresProjectionStore<CustomerSummaryProjection, CustomerSummarySql>;
    type OrderThroughput = PostgresProjectionStore<OrderThroughputProjection, OrderThroughputSql>;
    type OrderDetail = PostgresProjectionStore<OrderDetailProjection, OrderDetailSql>;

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
        Ok(sku_to_inventory_id::inventory_for(&self.pool, tenant, sku).await?)
    }

    async fn payment_for(
        &self,
        tenant: TenantId,
        order_id: Uuid,
    ) -> Result<Option<Uuid>, BoxError> {
        Ok(order_id_to_payment_id::payment_for(&self.pool, tenant, order_id).await?)
    }

    async fn order_page(
        &self,
        tenant: TenantId,
        offset: i32,
        limit: i32,
    ) -> Result<Vec<OrderListRow>, BoxError> {
        Ok(order_list::page(&self.pool, tenant, offset, limit).await?)
    }

    async fn dashboard_rows(
        &self,
        tenant: TenantId,
    ) -> Result<Vec<InventoryDashboardRow>, BoxError> {
        Ok(inventory_dashboard::all(&self.pool, tenant).await?)
    }

    async fn dashboard_row_for(
        &self,
        tenant: TenantId,
        sku: &str,
    ) -> Result<Option<InventoryDashboardRow>, BoxError> {
        Ok(inventory_dashboard::by_sku(&self.pool, tenant, sku).await?)
    }

    async fn summary_for(
        &self,
        tenant: TenantId,
        customer_id: Uuid,
    ) -> Result<Option<CustomerSummaryRow>, BoxError> {
        Ok(customer_summary::summary_for(&self.pool, tenant, customer_id).await?)
    }

    async fn throughput_buckets(
        &self,
        tenant: TenantId,
    ) -> Result<Vec<OrderThroughputRow>, BoxError> {
        Ok(order_throughput::buckets(&self.pool, tenant).await?)
    }

    async fn order_header(
        &self,
        tenant: TenantId,
        order_id: Uuid,
    ) -> Result<Option<OrderDetailRow>, BoxError> {
        Ok(order_detail::header(&self.pool, tenant, order_id).await?)
    }

    async fn order_lines(
        &self,
        tenant: TenantId,
        order_id: Uuid,
    ) -> Result<Vec<OrderDetailLineRow>, BoxError> {
        Ok(order_detail::lines(&self.pool, tenant, order_id).await?)
    }

    async fn order_timeline(
        &self,
        tenant: TenantId,
        order_id: Uuid,
    ) -> Result<Vec<OrderDetailTimelineRow>, BoxError> {
        Ok(order_detail::timeline(&self.pool, tenant, order_id).await?)
    }

    async fn roles_for(&self, user_id: Uuid) -> Result<BTreeSet<Role>, BoxError> {
        Ok(current_roles::roles_for(&self.pool, user_id).await?)
    }
}
