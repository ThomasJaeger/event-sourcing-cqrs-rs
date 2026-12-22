//! The summary as C#'s `ICustomerSummaryStore` reads it: one customer's row.

use std::str::FromStr as _;

use kernel::{TenantId, Timestamp};
use projection_postgres::Timestamptz;
use shared_kernel::{Currency, Decimal, Money};
use sqlx::Row as _;
use sqlx::postgres::{PgExecutor, PgRow};
use uuid::Uuid;

/// A customer's summary as the support view shows it: C#'s `CustomerSummaryRow`. A customer whose
/// every order was cancelled keeps a summary with no orders and the old last order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CustomerSummaryRow {
    pub customer_id: Uuid,
    pub order_count: i32,
    pub lifetime_value: Money,
    pub last_order_utc: Timestamp,
    pub last_updated_utc: Timestamp,
}

/// Why [`summary_for`] could not answer.
#[derive(Debug, thiserror::Error)]
pub enum CustomerSummaryError {
    /// The row holds a value no summary can have: an amount that is not a number, or a currency
    /// that is not a currency code. Only the projection writes the table, so such a row was
    /// written by hand or by a newer edition, and the query refuses it rather than show it
    /// wrongly.
    #[error(
        "the summary of customer {customer_id} holds the {column} {value:?}, which no summary can have"
    )]
    Unreadable {
        customer_id: Uuid,
        column: &'static str,
        value: String,
    },
    /// PostgreSQL could not run the query.
    #[error("the customer summary query failed")]
    Storage(#[from] sqlx::Error),
}

/// A customer's summary in a tenant, from PostgreSQL: C#'s `GetAsync`. `None` for a customer the
/// tenant has seen place no order.
pub async fn summary_for<'e>(
    executor: impl PgExecutor<'e>,
    tenant: TenantId,
    customer_id: Uuid,
) -> Result<Option<CustomerSummaryRow>, CustomerSummaryError> {
    let record = sqlx::query(
        "SELECT customer_id, order_count, \
                lifetime_value_amount::text AS lifetime_value_amount, lifetime_value_currency, \
                last_order_utc, last_updated_utc \
         FROM read_models.customer_summary WHERE customer_id = $1 AND tenant_id = $2",
    )
    .bind(customer_id)
    .bind(tenant.as_uuid())
    .fetch_optional(executor)
    .await?;
    record.as_ref().map(read_row).transpose()
}

// The amount is read as text so it keeps the scale it was stored with, as C#'s decimal does.
fn read_row(record: &PgRow) -> Result<CustomerSummaryRow, CustomerSummaryError> {
    let customer_id: Uuid = record.try_get("customer_id")?;
    let unreadable = |column: &'static str, value: String| CustomerSummaryError::Unreadable {
        customer_id,
        column,
        value,
    };
    let amount: String = record.try_get("lifetime_value_amount")?;
    let currency: String = record.try_get("lifetime_value_currency")?;
    Ok(CustomerSummaryRow {
        customer_id,
        order_count: record.try_get("order_count")?,
        lifetime_value: Money::new(
            Decimal::from_str(&amount)
                .map_err(|_| unreadable("lifetime_value_amount", amount.clone()))?,
            Currency::new(&currency)
                .map_err(|_| unreadable("lifetime_value_currency", currency.clone()))?,
        ),
        last_order_utc: record.try_get::<Timestamptz, _>("last_order_utc")?.0,
        last_updated_utc: record.try_get::<Timestamptz, _>("last_updated_utc")?.0,
    })
}
