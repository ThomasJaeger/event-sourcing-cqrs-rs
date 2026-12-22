//! An order's detail as C#'s `IOrderDetailStore` reads it: the header, the lines and the
//! timeline, each in its own query.

use std::str::FromStr;

use kernel::{TenantId, Timestamp};
use projection_postgres::Timestamptz;
use sales::OrderStatus;
use shared_kernel::{Address, Currency, Decimal, Money};
use sqlx::Row as _;
use sqlx::postgres::{PgExecutor, PgRow};
use uuid::Uuid;

/// An order's header: C#'s `OrderDetailRow`. Each instant is `None` until the event that sets it,
/// the total until the order is placed, and the address until one is set.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrderDetailRow {
    pub order_id: Uuid,
    pub customer_id: Uuid,
    pub status: OrderStatus,
    pub placed_utc: Option<Timestamp>,
    pub shipped_utc: Option<Timestamp>,
    pub cancelled_utc: Option<Timestamp>,
    pub completed_utc: Option<Timestamp>,
    pub returned_utc: Option<Timestamp>,
    pub total: Option<Money>,
    pub shipping_address: Option<Address>,
    pub last_updated_utc: Timestamp,
}

/// One of an order's lines: C#'s `OrderDetailLineRow`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrderDetailLineRow {
    pub order_id: Uuid,
    pub line_id: Uuid,
    pub sku: String,
    pub quantity: i32,
    pub unit_price: Money,
}

/// One event in an order's timeline: C#'s `OrderDetailTimelineRow`. The payload is the text
/// PostgreSQL prints for the `JSONB` it stored, which a reader parses rather than compares.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrderDetailTimelineRow {
    pub order_id: Uuid,
    pub global_position: i64,
    pub event_type: String,
    pub occurred_utc: Timestamp,
    pub payload: String,
}

/// Why an order's detail could not be read.
#[derive(Debug, thiserror::Error)]
pub enum OrderDetailReadError {
    /// A row holds a value no order can have: a status this edition does not define, an amount
    /// that is not a number, a currency that is not a currency code, or half of a pair the
    /// projection writes together. Only the projection writes the tables, so such a row was
    /// written by hand or by a newer edition, and the read refuses it rather than show it wrongly.
    #[error("order {order_id} holds the {column} {value:?}, which no order can have")]
    Unreadable {
        order_id: Uuid,
        column: &'static str,
        value: String,
    },
    /// PostgreSQL could not run the query.
    #[error("the order detail query failed")]
    Storage(#[from] sqlx::Error),
}

/// An order's header from PostgreSQL, or `None` when the tenant holds none: C#'s
/// `GetHeaderAsync`.
pub async fn header<'e>(
    executor: impl PgExecutor<'e>,
    tenant: TenantId,
    order_id: Uuid,
) -> Result<Option<OrderDetailRow>, OrderDetailReadError> {
    let record = sqlx::query(
        "SELECT order_id, customer_id, status, placed_utc, shipped_utc, cancelled_utc, \
                completed_utc, returned_utc, total_amount::text AS total_amount, total_currency, \
                shipping_address_street, shipping_address_city, shipping_address_postal_code, \
                shipping_address_country, last_updated_utc \
         FROM read_models.order_detail WHERE order_id = $1 AND tenant_id = $2",
    )
    .bind(order_id)
    .bind(tenant.as_uuid())
    .fetch_optional(executor)
    .await?;
    record.as_ref().map(read_header).transpose()
}

/// An order's lines from PostgreSQL, by line id: C#'s `GetLinesAsync`. Lines have no order of
/// their own in the events, so C# picked the key's.
pub async fn lines<'e>(
    executor: impl PgExecutor<'e>,
    tenant: TenantId,
    order_id: Uuid,
) -> Result<Vec<OrderDetailLineRow>, OrderDetailReadError> {
    let records = sqlx::query(
        "SELECT order_id, line_id, sku, quantity, unit_price_amount::text AS unit_price_amount, \
                unit_price_currency \
         FROM read_models.order_detail_lines WHERE order_id = $1 AND tenant_id = $2 \
         ORDER BY line_id",
    )
    .bind(order_id)
    .bind(tenant.as_uuid())
    .fetch_all(executor)
    .await?;
    records.iter().map(read_line).collect()
}

/// An order's timeline from PostgreSQL, in the order the events were recorded: C#'s
/// `GetTimelineAsync`.
pub async fn timeline<'e>(
    executor: impl PgExecutor<'e>,
    tenant: TenantId,
    order_id: Uuid,
) -> Result<Vec<OrderDetailTimelineRow>, OrderDetailReadError> {
    let records = sqlx::query(
        "SELECT order_id, global_position, event_type, occurred_utc, payload::text AS payload \
         FROM read_models.order_detail_timeline WHERE order_id = $1 AND tenant_id = $2 \
         ORDER BY global_position",
    )
    .bind(order_id)
    .bind(tenant.as_uuid())
    .fetch_all(executor)
    .await?;
    records
        .iter()
        .map(|record| {
            Ok(OrderDetailTimelineRow {
                order_id: record.try_get("order_id")?,
                global_position: record.try_get("global_position")?,
                event_type: record.try_get("event_type")?,
                occurred_utc: record.try_get::<Timestamptz, _>("occurred_utc")?.0,
                payload: record.try_get("payload")?,
            })
        })
        .collect()
}

// C# reads the total when its amount is there, and the address when its street is; the other
// half of each pair must then be there too. Amounts are read as text so they keep the scale they
// were stored with, as C#'s decimal does.
fn read_header(record: &PgRow) -> Result<OrderDetailRow, OrderDetailReadError> {
    let order_id: Uuid = record.try_get("order_id")?;
    let unreadable =
        |column: &'static str, value: Option<String>| OrderDetailReadError::Unreadable {
            order_id,
            column,
            value: value.unwrap_or_else(|| "null".to_owned()),
        };
    let status: String = record.try_get("status")?;
    let amount: Option<String> = record.try_get("total_amount")?;
    let currency: Option<String> = record.try_get("total_currency")?;
    let total = match amount {
        None => None,
        Some(amount) => Some(Money::new(
            Decimal::from_str(&amount).map_err(|_| unreadable("total_amount", Some(amount)))?,
            currency
                .as_deref()
                .and_then(|code| Currency::new(code).ok())
                .ok_or_else(|| unreadable("total_currency", currency.clone()))?,
        )),
    };
    let street: Option<String> = record.try_get("shipping_address_street")?;
    let shipping_address = match street {
        None => None,
        Some(street) => {
            let part = |column: &'static str| -> Result<String, OrderDetailReadError> {
                record
                    .try_get::<Option<String>, _>(column)?
                    .ok_or_else(|| unreadable(column, None))
            };
            Some(Address {
                street,
                city: part("shipping_address_city")?,
                postal_code: part("shipping_address_postal_code")?,
                country: part("shipping_address_country")?,
            })
        }
    };
    let instant = |column: &'static str| -> Result<Option<Timestamp>, sqlx::Error> {
        Ok(record
            .try_get::<Option<Timestamptz>, _>(column)?
            .map(|Timestamptz(instant)| instant))
    };
    Ok(OrderDetailRow {
        order_id,
        customer_id: record.try_get("customer_id")?,
        status: OrderStatus::named(&status)
            .ok_or_else(|| unreadable("status", Some(status.clone())))?,
        placed_utc: instant("placed_utc")?,
        shipped_utc: instant("shipped_utc")?,
        cancelled_utc: instant("cancelled_utc")?,
        completed_utc: instant("completed_utc")?,
        returned_utc: instant("returned_utc")?,
        total,
        shipping_address,
        last_updated_utc: record.try_get::<Timestamptz, _>("last_updated_utc")?.0,
    })
}

fn read_line(record: &PgRow) -> Result<OrderDetailLineRow, OrderDetailReadError> {
    let order_id: Uuid = record.try_get("order_id")?;
    let unreadable = |column: &'static str, value: String| OrderDetailReadError::Unreadable {
        order_id,
        column,
        value,
    };
    let amount: String = record.try_get("unit_price_amount")?;
    let currency: String = record.try_get("unit_price_currency")?;
    Ok(OrderDetailLineRow {
        order_id,
        line_id: record.try_get("line_id")?,
        sku: record.try_get("sku")?,
        quantity: record.try_get("quantity")?,
        unit_price: Money::new(
            Decimal::from_str(&amount)
                .map_err(|_| unreadable("unit_price_amount", amount.clone()))?,
            Currency::new(&currency)
                .map_err(|_| unreadable("unit_price_currency", currency.clone()))?,
        ),
    })
}
