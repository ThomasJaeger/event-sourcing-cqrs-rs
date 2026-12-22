//! The order detail's SQL over the shared schema: the C# statements' semantics, row for row.

use kernel::{TenantId, Timestamp};
use projection::columns;
use projection::{Notification, Row, Rows};
use projection_postgres::{SqlTables, Timestamptz};
use sales::OrderStatus;
use shared_kernel::{Address, Money};
use sqlx::Row as _;
use sqlx::postgres::PgConnection;
use uuid::Uuid;

use crate::projection::{Milestone, OrderDetailChange, OrderRef, TimelineEntry, Write};
use crate::row::{
    AUTHORIZED_UTC, HeaderRow, LineRow, PAYMENT_ID, RecordRow, SCHEDULED_UTC, SHIPMENT_ID,
    TimelineRow,
};
use crate::{
    ORDER_DETAIL, ORDER_DETAIL_LINES, ORDER_DETAIL_PAYMENTS, ORDER_DETAIL_SHIPMENTS,
    ORDER_DETAIL_TIMELINE,
};

/// The order detail's tables in PostgreSQL, for a `PostgresProjectionStore`.
#[derive(Debug)]
pub struct OrderDetailSql;

impl SqlTables for OrderDetailSql {
    type Change = OrderDetailChange;

    const TABLES: &'static [&'static str] = &[
        ORDER_DETAIL,
        ORDER_DETAIL_LINES,
        ORDER_DETAIL_PAYMENTS,
        ORDER_DETAIL_SHIPMENTS,
        ORDER_DETAIL_TIMELINE,
    ];

    async fn write(
        connection: &mut PgConnection,
        tenant: TenantId,
        change: &OrderDetailChange,
    ) -> Result<Option<Notification>, sqlx::Error> {
        let Some(order_id) = order_of(&mut *connection, tenant, change.order).await? else {
            return Ok(None);
        };
        let recorded = change.entry.occurred_utc;
        apply(&mut *connection, tenant, order_id, &change.write, recorded).await?;
        enter(connection, tenant, order_id, &change.entry).await?;
        Ok(Some(Notification {
            resource_id: order_id.to_string(),
            event_name: change.entry.event_type,
        }))
    }

    async fn rows(connection: &mut PgConnection) -> Result<Rows, sqlx::Error> {
        let headers = header_rows(&mut *connection).await?;
        let lines = line_rows(&mut *connection).await?;
        let payments = record_rows(&mut *connection, Records::PAYMENTS).await?;
        let shipments = record_rows(&mut *connection, Records::SHIPMENTS).await?;
        let timeline = timeline_rows(connection).await?;
        Ok(Rows::from([
            (ORDER_DETAIL.to_owned(), headers),
            (ORDER_DETAIL_LINES.to_owned(), lines),
            (ORDER_DETAIL_PAYMENTS.to_owned(), payments),
            (ORDER_DETAIL_SHIPMENTS.to_owned(), shipments),
            (ORDER_DETAIL_TIMELINE.to_owned(), timeline),
        ]))
    }
}

// The order an event belongs to: named by the event, or found through the shipment's or the
// payment's record. No record means the projection never saw the event that names the order.
async fn order_of(
    connection: &mut PgConnection,
    tenant: TenantId,
    order: OrderRef,
) -> Result<Option<Uuid>, sqlx::Error> {
    let (sql, id) = match order {
        OrderRef::Order(order_id) => return Ok(Some(order_id)),
        OrderRef::Shipment(shipment_id) => (
            "SELECT order_id FROM read_models.order_detail_shipments \
             WHERE shipment_id = $1 AND tenant_id = $2",
            shipment_id,
        ),
        OrderRef::Payment(payment_id) => (
            "SELECT order_id FROM read_models.order_detail_payments \
             WHERE payment_id = $1 AND tenant_id = $2",
            payment_id,
        ),
    };
    sqlx::query_scalar(sql)
        .bind(id)
        .bind(tenant.as_uuid())
        .fetch_optional(connection)
        .await
}

async fn apply(
    connection: &mut PgConnection,
    tenant: TenantId,
    order_id: Uuid,
    write: &Write,
    recorded: Timestamp,
) -> Result<(), sqlx::Error> {
    match write {
        Write::Open { customer_id } => {
            open(connection, tenant, order_id, *customer_id, recorded).await
        }
        Write::AddLine {
            line_id,
            sku,
            quantity,
            unit_price,
        } => {
            let line = (*line_id, sku.as_str(), *quantity, unit_price);
            add_line(connection, tenant, order_id, line).await
        }
        Write::RemoveLine { line_id } => remove_line(connection, tenant, order_id, *line_id).await,
        Write::SetAddress(address) => {
            set_address(connection, tenant, order_id, address, recorded).await
        }
        Write::Place { total, placed_utc } => {
            place(connection, tenant, order_id, total, *placed_utc, recorded).await
        }
        Write::Reach {
            milestone,
            reached_utc,
        } => {
            reach(
                connection,
                tenant,
                order_id,
                *milestone,
                *reached_utc,
                recorded,
            )
            .await
        }
        Write::MarkReturned { returned_utc } => {
            mark_returned(connection, tenant, order_id, *returned_utc, recorded).await
        }
        Write::RecordShipment {
            shipment_id,
            scheduled_utc,
        } => {
            let record = (*shipment_id, *scheduled_utc);
            file(connection, tenant, order_id, Records::SHIPMENTS, record).await
        }
        Write::RecordPayment {
            payment_id,
            authorized_utc,
        } => {
            let record = (*payment_id, *authorized_utc);
            file(connection, tenant, order_id, Records::PAYMENTS, record).await
        }
        Write::Nothing => Ok(()),
    }
}

// DO NOTHING: a draft delivered again keeps the first row. The other columns stay null until the
// events that set them.
async fn open(
    connection: &mut PgConnection,
    tenant: TenantId,
    order_id: Uuid,
    customer_id: Uuid,
    recorded: Timestamp,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO read_models.order_detail \
             (order_id, customer_id, status, last_updated_utc, tenant_id) \
         VALUES ($1, $2, $3, $4, $5) \
         ON CONFLICT (tenant_id, order_id) DO NOTHING",
    )
    .bind(order_id)
    .bind(customer_id)
    .bind(OrderStatus::Draft.to_string())
    .bind(Timestamptz(recorded))
    .bind(tenant.as_uuid())
    .execute(connection)
    .await?;
    Ok(())
}

// A plain INSERT, as C#'s: a line id the order already holds violates the key and fails the
// delivery. PostgreSQL rounds the price to the column's four places and refuses one too large.
async fn add_line(
    connection: &mut PgConnection,
    tenant: TenantId,
    order_id: Uuid,
    (line_id, sku, quantity, unit_price): (Uuid, &str, i32, &Money),
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO read_models.order_detail_lines \
             (order_id, line_id, sku, quantity, unit_price_amount, unit_price_currency, tenant_id) \
         VALUES ($1, $2, $3, $4, $5, $6, $7)",
    )
    .bind(order_id)
    .bind(line_id)
    .bind(sku)
    .bind(quantity)
    .bind(unit_price.amount())
    .bind(unit_price.currency().to_string())
    .bind(tenant.as_uuid())
    .execute(connection)
    .await?;
    Ok(())
}

async fn remove_line(
    connection: &mut PgConnection,
    tenant: TenantId,
    order_id: Uuid,
    line_id: Uuid,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "DELETE FROM read_models.order_detail_lines \
         WHERE order_id = $1 AND line_id = $2 AND tenant_id = $3",
    )
    .bind(order_id)
    .bind(line_id)
    .bind(tenant.as_uuid())
    .execute(connection)
    .await?;
    Ok(())
}

async fn set_address(
    connection: &mut PgConnection,
    tenant: TenantId,
    order_id: Uuid,
    address: &Address,
    recorded: Timestamp,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE read_models.order_detail \
         SET shipping_address_street = $1, shipping_address_city = $2, \
             shipping_address_postal_code = $3, shipping_address_country = $4, \
             last_updated_utc = $5 \
         WHERE order_id = $6 AND tenant_id = $7",
    )
    .bind(&address.street)
    .bind(&address.city)
    .bind(&address.postal_code)
    .bind(&address.country)
    .bind(Timestamptz(recorded))
    .bind(order_id)
    .bind(tenant.as_uuid())
    .execute(connection)
    .await?;
    Ok(())
}

// C#'s Npgsql sends each statement unprepared, so PostgreSQL plans it with the bound values and
// fits the total to its column while planning, before it looks for the row: a total the column
// cannot hold fails even for an order whose header the tenant does not hold. sqlx reuses a
// prepared statement, whose generic plan would fit the total only to a row it updates, so the
// total is fitted here first, the same way on every execution.
async fn place(
    connection: &mut PgConnection,
    tenant: TenantId,
    order_id: Uuid,
    total: &Money,
    placed_utc: Timestamp,
    recorded: Timestamp,
) -> Result<(), sqlx::Error> {
    columns::numeric_18_4(total.amount()).map_err(|error| sqlx::Error::Encode(Box::new(error)))?;
    sqlx::query(
        "UPDATE read_models.order_detail \
         SET status = $1, placed_utc = $2, total_amount = $3, total_currency = $4, \
             last_updated_utc = $5 \
         WHERE order_id = $6 AND tenant_id = $7",
    )
    .bind(OrderStatus::Placed.to_string())
    .bind(Timestamptz(placed_utc))
    .bind(total.amount())
    .bind(total.currency().to_string())
    .bind(Timestamptz(recorded))
    .bind(order_id)
    .bind(tenant.as_uuid())
    .execute(connection)
    .await?;
    Ok(())
}

async fn reach(
    connection: &mut PgConnection,
    tenant: TenantId,
    order_id: Uuid,
    milestone: Milestone,
    reached_utc: Timestamp,
    recorded: Timestamp,
) -> Result<(), sqlx::Error> {
    let sql = match milestone {
        Milestone::Shipped => {
            "UPDATE read_models.order_detail \
             SET status = $1, shipped_utc = $2, last_updated_utc = $3 \
             WHERE order_id = $4 AND tenant_id = $5"
        }
        Milestone::Cancelled => {
            "UPDATE read_models.order_detail \
             SET status = $1, cancelled_utc = $2, last_updated_utc = $3 \
             WHERE order_id = $4 AND tenant_id = $5"
        }
        Milestone::Completed => {
            "UPDATE read_models.order_detail \
             SET status = $1, completed_utc = $2, last_updated_utc = $3 \
             WHERE order_id = $4 AND tenant_id = $5"
        }
    };
    sqlx::query(sql)
        .bind(milestone.status().to_string())
        .bind(Timestamptz(reached_utc))
        .bind(Timestamptz(recorded))
        .bind(order_id)
        .bind(tenant.as_uuid())
        .execute(connection)
        .await?;
    Ok(())
}

async fn mark_returned(
    connection: &mut PgConnection,
    tenant: TenantId,
    order_id: Uuid,
    returned_utc: Timestamp,
    recorded: Timestamp,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE read_models.order_detail \
         SET returned_utc = $1, last_updated_utc = $2 \
         WHERE order_id = $3 AND tenant_id = $4",
    )
    .bind(Timestamptz(returned_utc))
    .bind(Timestamptz(recorded))
    .bind(order_id)
    .bind(tenant.as_uuid())
    .execute(connection)
    .await?;
    Ok(())
}

// One of the two private records: its table, the name of its id column and of its instant.
#[derive(Clone, Copy)]
struct Records {
    insert: &'static str,
    select: &'static str,
    id_column: &'static str,
    at_column: &'static str,
}

impl Records {
    const SHIPMENTS: Self = Self {
        insert: "INSERT INTO read_models.order_detail_shipments \
                     (shipment_id, order_id, scheduled_utc, tenant_id) \
                 VALUES ($1, $2, $3, $4) \
                 ON CONFLICT (tenant_id, shipment_id) DO NOTHING",
        select: "SELECT tenant_id, shipment_id AS id, order_id, scheduled_utc AS at \
                 FROM read_models.order_detail_shipments ORDER BY tenant_id, shipment_id",
        id_column: SHIPMENT_ID,
        at_column: SCHEDULED_UTC,
    };

    const PAYMENTS: Self = Self {
        insert: "INSERT INTO read_models.order_detail_payments \
                     (payment_id, order_id, authorized_utc, tenant_id) \
                 VALUES ($1, $2, $3, $4) \
                 ON CONFLICT (tenant_id, payment_id) DO NOTHING",
        select: "SELECT tenant_id, payment_id AS id, order_id, authorized_utc AS at \
                 FROM read_models.order_detail_payments ORDER BY tenant_id, payment_id",
        id_column: PAYMENT_ID,
        at_column: AUTHORIZED_UTC,
    };
}

// DO NOTHING: a shipment or a payment recorded again keeps its first order.
async fn file(
    connection: &mut PgConnection,
    tenant: TenantId,
    order_id: Uuid,
    records: Records,
    (id, at): (Uuid, Timestamp),
) -> Result<(), sqlx::Error> {
    sqlx::query(records.insert)
        .bind(id)
        .bind(order_id)
        .bind(Timestamptz(at))
        .bind(tenant.as_uuid())
        .execute(connection)
        .await?;
    Ok(())
}

// DO NOTHING on the order and position, C#'s defense in depth: the checkpoint already keeps an
// event from being entered twice. The payload is the codec's text, cast to JSONB.
async fn enter(
    connection: &mut PgConnection,
    tenant: TenantId,
    order_id: Uuid,
    entry: &TimelineEntry,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO read_models.order_detail_timeline \
             (order_id, global_position, event_type, occurred_utc, payload, tenant_id) \
         VALUES ($1, $2, $3, $4, CAST($5 AS JSONB), $6) \
         ON CONFLICT (order_id, global_position) DO NOTHING",
    )
    .bind(order_id)
    .bind(entry.global_position)
    .bind(entry.event_type)
    .bind(Timestamptz(entry.occurred_utc))
    .bind(&entry.payload)
    .bind(tenant.as_uuid())
    .execute(connection)
    .await?;
    Ok(())
}

async fn header_rows(connection: &mut PgConnection) -> Result<Vec<Row>, sqlx::Error> {
    let records = sqlx::query(
        "SELECT tenant_id, order_id, customer_id, status, placed_utc, shipped_utc, \
                cancelled_utc, completed_utc, returned_utc, \
                total_amount::text AS total_amount, total_currency, \
                shipping_address_street, shipping_address_city, \
                shipping_address_postal_code, shipping_address_country, last_updated_utc \
         FROM read_models.order_detail ORDER BY tenant_id, order_id",
    )
    .fetch_all(connection)
    .await?;
    records
        .iter()
        .map(|record| {
            let instant = |column: &str| -> Result<Option<Timestamp>, sqlx::Error> {
                Ok(record
                    .try_get::<Option<Timestamptz>, _>(column)?
                    .map(|Timestamptz(instant)| instant))
            };
            Ok(Row::from(HeaderRow {
                tenant_id: record.try_get("tenant_id")?,
                order_id: record.try_get("order_id")?,
                customer_id: record.try_get("customer_id")?,
                status: record.try_get("status")?,
                placed_utc: instant("placed_utc")?,
                shipped_utc: instant("shipped_utc")?,
                cancelled_utc: instant("cancelled_utc")?,
                completed_utc: instant("completed_utc")?,
                returned_utc: instant("returned_utc")?,
                total_amount: record.try_get("total_amount")?,
                total_currency: record.try_get("total_currency")?,
                shipping_address_street: record.try_get("shipping_address_street")?,
                shipping_address_city: record.try_get("shipping_address_city")?,
                shipping_address_postal_code: record.try_get("shipping_address_postal_code")?,
                shipping_address_country: record.try_get("shipping_address_country")?,
                last_updated_utc: record.try_get::<Timestamptz, _>("last_updated_utc")?.0,
            }))
        })
        .collect()
}

async fn line_rows(connection: &mut PgConnection) -> Result<Vec<Row>, sqlx::Error> {
    let records = sqlx::query(
        "SELECT tenant_id, order_id, line_id, sku, quantity, \
                unit_price_amount::text AS unit_price_amount, unit_price_currency \
         FROM read_models.order_detail_lines ORDER BY tenant_id, order_id, line_id",
    )
    .fetch_all(connection)
    .await?;
    records
        .iter()
        .map(|record| {
            Ok(Row::from(LineRow {
                tenant_id: record.try_get("tenant_id")?,
                order_id: record.try_get("order_id")?,
                line_id: record.try_get("line_id")?,
                sku: record.try_get("sku")?,
                quantity: record.try_get("quantity")?,
                unit_price_amount: record.try_get("unit_price_amount")?,
                unit_price_currency: record.try_get("unit_price_currency")?,
            }))
        })
        .collect()
}

async fn record_rows(
    connection: &mut PgConnection,
    records: Records,
) -> Result<Vec<Row>, sqlx::Error> {
    let found = sqlx::query(records.select).fetch_all(connection).await?;
    found
        .iter()
        .map(|record| {
            Ok(Row::from(RecordRow {
                tenant_id: record.try_get("tenant_id")?,
                id_column: records.id_column,
                id: record.try_get("id")?,
                order_id: record.try_get("order_id")?,
                at_column: records.at_column,
                at: record.try_get::<Timestamptz, _>("at")?.0,
            }))
        })
        .collect()
}

// By order, then position, the key's order. The key leaves the tenant out, so two tenants'
// entries for one order id interleave by position.
async fn timeline_rows(connection: &mut PgConnection) -> Result<Vec<Row>, sqlx::Error> {
    let records = sqlx::query(
        "SELECT tenant_id, order_id, global_position, event_type, occurred_utc, \
                payload::text AS payload \
         FROM read_models.order_detail_timeline ORDER BY order_id, global_position",
    )
    .fetch_all(connection)
    .await?;
    records
        .iter()
        .map(|record| {
            Ok(Row::from(TimelineRow {
                tenant_id: record.try_get("tenant_id")?,
                order_id: record.try_get("order_id")?,
                global_position: record.try_get("global_position")?,
                event_type: record.try_get("event_type")?,
                occurred_utc: record.try_get::<Timestamptz, _>("occurred_utc")?.0,
                payload: record.try_get("payload")?,
            }))
        })
        .collect()
}
