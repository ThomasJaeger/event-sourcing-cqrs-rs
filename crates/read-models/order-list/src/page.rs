//! A page of the order list, newest first, as C#'s `IOrderListStore.GetPageAsync` reads it.

use std::str::FromStr;

use kernel::{TenantId, Timestamp};
use projection_postgres::Timestamptz;
use sales::OrderStatus;
use shared_kernel::{Currency, Decimal, Money};
use sqlx::Row as _;
use sqlx::postgres::{PgExecutor, PgRow};
use uuid::Uuid;

/// The most rows a page holds, whatever the caller asks for: C#'s clamp, which keeps a
/// pathological request from scanning the whole table.
pub const PAGE_LIMIT: i32 = 200;

/// One order as the list shows it: C#'s `OrderListRow`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrderListRow {
    pub order_id: Uuid,
    pub customer_id: Uuid,
    pub status: OrderStatus,
    pub total: Money,
    pub placed_utc: Timestamp,
    pub last_updated_utc: Timestamp,
    pub is_returned: bool,
    pub returned_utc: Option<Timestamp>,
}

/// Where a page starts and how many rows it may hold, after C#'s clamp: a negative offset starts
/// at the first row, and the limit is held between 0 and [`PAGE_LIMIT`]. `None` for a page that
/// can hold nothing.
pub(crate) fn bounds(offset: i32, limit: i32) -> Option<(u32, u32)> {
    let limit = limit.clamp(0, PAGE_LIMIT).unsigned_abs();
    (limit > 0).then(|| (offset.max(0).unsigned_abs(), limit))
}

/// Newest first: by placement, latest first, and by order id, highest first, among orders placed
/// at the same instant. Both stores order a page this way.
pub(crate) fn newest_first(a: &OrderListRow, b: &OrderListRow) -> std::cmp::Ordering {
    (b.placed_utc, b.order_id).cmp(&(a.placed_utc, a.order_id))
}

/// Why [`page`] could not answer.
#[derive(Debug, thiserror::Error)]
pub enum OrderPageError {
    /// A row holds a value no order can have: a status this edition does not define, an amount
    /// that is not a number, or a currency that is not a currency code. Only the projection
    /// writes the table, so such a row was written by hand or by a newer edition, and the page
    /// refuses it rather than show it wrongly.
    #[error("order {order_id} holds the {column} {value:?}, which no order can have")]
    Unreadable {
        order_id: Uuid,
        column: &'static str,
        value: String,
    },
    /// PostgreSQL could not run the query.
    #[error("the order list query failed")]
    Storage(#[from] sqlx::Error),
}

/// A page of a tenant's orders, newest first, from PostgreSQL: C#'s `GetPageAsync`, with its
/// clamp and its order. A limit of zero or less answers an empty page without a query.
pub async fn page<'e>(
    executor: impl PgExecutor<'e>,
    tenant: TenantId,
    offset: i32,
    limit: i32,
) -> Result<Vec<OrderListRow>, OrderPageError> {
    let Some((offset, limit)) = bounds(offset, limit) else {
        return Ok(Vec::new());
    };
    let records = sqlx::query(
        "SELECT order_id, customer_id, status, total_amount::text AS total_amount, \
                total_currency, placed_utc, last_updated_utc, is_returned, returned_utc \
         FROM read_models.order_list \
         WHERE tenant_id = $1 \
         ORDER BY placed_utc DESC, order_id DESC \
         LIMIT $2 OFFSET $3",
    )
    .bind(tenant.as_uuid())
    .bind(i64::from(limit))
    .bind(i64::from(offset))
    .fetch_all(executor)
    .await?;
    records.iter().map(read_row).collect()
}

// The amount is read as text so it keeps the scale it was stored with, as C#'s decimal does.
fn read_row(record: &PgRow) -> Result<OrderListRow, OrderPageError> {
    let order_id: Uuid = record.try_get("order_id")?;
    let unreadable = |column: &'static str, value: String| OrderPageError::Unreadable {
        order_id,
        column,
        value,
    };
    let status: String = record.try_get("status")?;
    let amount: String = record.try_get("total_amount")?;
    let currency: String = record.try_get("total_currency")?;
    Ok(OrderListRow {
        order_id,
        customer_id: record.try_get("customer_id")?,
        status: OrderStatus::named(&status).ok_or_else(|| unreadable("status", status.clone()))?,
        total: Money::new(
            Decimal::from_str(&amount).map_err(|_| unreadable("total_amount", amount.clone()))?,
            Currency::new(&currency).map_err(|_| unreadable("total_currency", currency.clone()))?,
        ),
        placed_utc: record.try_get::<Timestamptz, _>("placed_utc")?.0,
        last_updated_utc: record.try_get::<Timestamptz, _>("last_updated_utc")?.0,
        is_returned: record.try_get("is_returned")?,
        returned_utc: record
            .try_get::<Option<Timestamptz>, _>("returned_utc")?
            .map(|Timestamptz(returned)| returned),
    })
}
