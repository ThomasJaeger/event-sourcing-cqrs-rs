//! The order detail's tables in memory, for its specification and for tests of what reads it.

use std::collections::BTreeMap;

use kernel::{TenantId, Timestamp};
use projection::columns::{self, ColumnError};
use projection::{Notification, Row, Rows, Tables};
use sales::OrderStatus;
use shared_kernel::{Address, Currency, Decimal, Money};
use uuid::Uuid;

use crate::projection::{Milestone, OrderDetailChange, OrderRef, TimelineEntry, Write};
use crate::query::{OrderDetailLineRow, OrderDetailRow, OrderDetailTimelineRow};
use crate::row::{
    AUTHORIZED_UTC, HeaderRow, LineRow, PAYMENT_ID, RecordRow, SCHEDULED_UTC, SHIPMENT_ID,
    TimelineRow,
};
use crate::{
    ORDER_DETAIL, ORDER_DETAIL_LINES, ORDER_DETAIL_PAYMENTS, ORDER_DETAIL_SHIPMENTS,
    ORDER_DETAIL_TIMELINE,
};

/// The five tables, keyed as their primary keys are. The timeline's key leaves the tenant out,
/// as C#'s does: an event's position is unique across every tenant's log.
#[derive(Debug, Default)]
pub struct OrderDetailTables {
    headers: BTreeMap<(TenantId, Uuid), Header>,
    lines: BTreeMap<(TenantId, Uuid, Uuid), Line>,
    timeline: BTreeMap<(Uuid, i64), Entry>,
    shipments: BTreeMap<(TenantId, Uuid), Record>,
    payments: BTreeMap<(TenantId, Uuid), Record>,
}

// What a row stores, every value already through its column's rule.
#[derive(Debug)]
struct Header {
    customer_id: Uuid,
    status: OrderStatus,
    placed_utc: Option<Timestamp>,
    shipped_utc: Option<Timestamp>,
    cancelled_utc: Option<Timestamp>,
    completed_utc: Option<Timestamp>,
    returned_utc: Option<Timestamp>,
    total: Option<(Decimal, Currency)>,
    shipping_address: Option<Address>,
    last_updated_utc: Timestamp,
}

#[derive(Debug)]
struct Line {
    sku: String,
    quantity: i32,
    unit_price_amount: Decimal,
    unit_price_currency: Currency,
}

#[derive(Debug)]
struct Entry {
    tenant: TenantId,
    event_type: &'static str,
    occurred_utc: Timestamp,
    payload: String,
}

#[derive(Debug)]
struct Record {
    order_id: Uuid,
    at: Timestamp,
}

impl Tables for OrderDetailTables {
    type Change = OrderDetailChange;

    fn write(
        &mut self,
        tenant: TenantId,
        change: &OrderDetailChange,
    ) -> Result<Option<Notification>, ColumnError> {
        let Some(order_id) = self.order_of(tenant, change.order) else {
            return Ok(None);
        };
        // Everything PostgreSQL could refuse is fitted to its column before anything is written,
        // so a refused delivery changes nothing.
        let payload = columns::jsonb(&change.entry.payload)?;
        let recorded = columns::timestamptz(change.entry.occurred_utc);
        self.apply(tenant, order_id, &change.write, recorded)?;
        self.enter(tenant, order_id, &change.entry, payload, recorded);
        Ok(Some(Notification {
            resource_id: order_id.to_string(),
            event_name: change.entry.event_type,
        }))
    }

    fn rows(&self) -> Rows {
        Rows::from([
            (ORDER_DETAIL.to_owned(), self.header_rows()),
            (ORDER_DETAIL_LINES.to_owned(), self.line_rows()),
            (
                ORDER_DETAIL_PAYMENTS.to_owned(),
                record_rows(&self.payments, PAYMENT_ID, AUTHORIZED_UTC),
            ),
            (
                ORDER_DETAIL_SHIPMENTS.to_owned(),
                record_rows(&self.shipments, SHIPMENT_ID, SCHEDULED_UTC),
            ),
            (ORDER_DETAIL_TIMELINE.to_owned(), self.timeline_rows()),
        ])
    }
}

impl OrderDetailTables {
    fn order_of(&self, tenant: TenantId, order: OrderRef) -> Option<Uuid> {
        match order {
            OrderRef::Order(order_id) => Some(order_id),
            OrderRef::Shipment(shipment_id) => self
                .shipments
                .get(&(tenant, shipment_id))
                .map(|record| record.order_id),
            OrderRef::Payment(payment_id) => self
                .payments
                .get(&(tenant, payment_id))
                .map(|record| record.order_id),
        }
    }

    // Each arm refuses before it writes. A header the tenant does not hold takes no write, as
    // C#'s UPDATE matches no row.
    fn apply(
        &mut self,
        tenant: TenantId,
        order_id: Uuid,
        write: &Write,
        recorded: Timestamp,
    ) -> Result<(), ColumnError> {
        let key = (tenant, order_id);
        match write {
            Write::Open { customer_id } => {
                self.headers.entry(key).or_insert_with(|| Header {
                    customer_id: *customer_id,
                    status: OrderStatus::Draft,
                    placed_utc: None,
                    shipped_utc: None,
                    cancelled_utc: None,
                    completed_utc: None,
                    returned_utc: None,
                    total: None,
                    shipping_address: None,
                    last_updated_utc: recorded,
                });
            }
            Write::AddLine {
                line_id,
                sku,
                quantity,
                unit_price,
            } => {
                let unit_price_amount = columns::numeric_18_4(unit_price.amount())?;
                let line = (tenant, order_id, *line_id);
                if self.lines.contains_key(&line) {
                    return Err(ColumnError::DuplicateKey {
                        constraint: "pk_order_detail_lines",
                    });
                }
                self.lines.insert(
                    line,
                    Line {
                        sku: sku.clone(),
                        quantity: *quantity,
                        unit_price_amount,
                        unit_price_currency: unit_price.currency(),
                    },
                );
            }
            Write::RemoveLine { line_id } => {
                self.lines.remove(&(tenant, order_id, *line_id));
            }
            Write::SetAddress(address) => {
                if let Some(header) = self.headers.get_mut(&key) {
                    header.shipping_address = Some(address.clone());
                    header.last_updated_utc = recorded;
                }
            }
            Write::Place { total, placed_utc } => {
                // PostgreSQL fits the bound total to its column while it plans the UPDATE, before
                // it looks for the row, so a total the column cannot hold fails even for an
                // order whose header the tenant does not hold.
                let amount = columns::numeric_18_4(total.amount())?;
                if let Some(header) = self.headers.get_mut(&key) {
                    header.status = OrderStatus::Placed;
                    header.placed_utc = Some(columns::timestamptz(*placed_utc));
                    header.total = Some((amount, total.currency()));
                    header.last_updated_utc = recorded;
                }
            }
            Write::Reach {
                milestone,
                reached_utc,
            } => {
                if let Some(header) = self.headers.get_mut(&key) {
                    header.status = milestone.status();
                    let stamp = Some(columns::timestamptz(*reached_utc));
                    match milestone {
                        Milestone::Shipped => header.shipped_utc = stamp,
                        Milestone::Cancelled => header.cancelled_utc = stamp,
                        Milestone::Completed => header.completed_utc = stamp,
                    }
                    header.last_updated_utc = recorded;
                }
            }
            Write::MarkReturned { returned_utc } => {
                if let Some(header) = self.headers.get_mut(&key) {
                    header.returned_utc = Some(columns::timestamptz(*returned_utc));
                    header.last_updated_utc = recorded;
                }
            }
            Write::RecordShipment {
                shipment_id,
                scheduled_utc,
            } => {
                self.shipments
                    .entry((tenant, *shipment_id))
                    .or_insert_with(|| Record {
                        order_id,
                        at: columns::timestamptz(*scheduled_utc),
                    });
            }
            Write::RecordPayment {
                payment_id,
                authorized_utc,
            } => {
                self.payments
                    .entry((tenant, *payment_id))
                    .or_insert_with(|| Record {
                        order_id,
                        at: columns::timestamptz(*authorized_utc),
                    });
            }
            Write::Nothing => {}
        }
        Ok(())
    }

    // An entry already at the order and position keeps its first observation, as C#'s
    // ON CONFLICT DO NOTHING keeps it.
    fn enter(
        &mut self,
        tenant: TenantId,
        order_id: Uuid,
        entry: &TimelineEntry,
        payload: String,
        recorded: Timestamp,
    ) {
        self.timeline
            .entry((order_id, entry.global_position))
            .or_insert_with(|| Entry {
                tenant,
                event_type: entry.event_type,
                occurred_utc: recorded,
                payload,
            });
    }

    fn header_rows(&self) -> Vec<Row> {
        self.headers
            .iter()
            .map(|((tenant, order_id), header)| {
                let address = header.shipping_address.as_ref();
                Row::from(HeaderRow {
                    tenant_id: tenant.as_uuid(),
                    order_id: *order_id,
                    customer_id: header.customer_id,
                    status: header.status.to_string(),
                    placed_utc: header.placed_utc,
                    shipped_utc: header.shipped_utc,
                    cancelled_utc: header.cancelled_utc,
                    completed_utc: header.completed_utc,
                    returned_utc: header.returned_utc,
                    total_amount: header.total.map(|(amount, _)| amount.to_string()),
                    total_currency: header.total.map(|(_, currency)| currency.to_string()),
                    shipping_address_street: address.map(|address| address.street.clone()),
                    shipping_address_city: address.map(|address| address.city.clone()),
                    shipping_address_postal_code: address
                        .map(|address| address.postal_code.clone()),
                    shipping_address_country: address.map(|address| address.country.clone()),
                    last_updated_utc: header.last_updated_utc,
                })
            })
            .collect()
    }

    fn line_rows(&self) -> Vec<Row> {
        self.lines
            .iter()
            .map(|((tenant, order_id, line_id), line)| {
                Row::from(LineRow {
                    tenant_id: tenant.as_uuid(),
                    order_id: *order_id,
                    line_id: *line_id,
                    sku: line.sku.clone(),
                    quantity: line.quantity,
                    unit_price_amount: line.unit_price_amount.to_string(),
                    unit_price_currency: line.unit_price_currency.to_string(),
                })
            })
            .collect()
    }

    fn timeline_rows(&self) -> Vec<Row> {
        self.timeline
            .iter()
            .map(|((order_id, global_position), entry)| {
                Row::from(TimelineRow {
                    tenant_id: entry.tenant.as_uuid(),
                    order_id: *order_id,
                    global_position: *global_position,
                    event_type: entry.event_type.to_owned(),
                    occurred_utc: entry.occurred_utc,
                    payload: entry.payload.clone(),
                })
            })
            .collect()
    }
}

fn record_rows(
    records: &BTreeMap<(TenantId, Uuid), Record>,
    id_column: &'static str,
    at_column: &'static str,
) -> Vec<Row> {
    records
        .iter()
        .map(|((tenant, id), record)| {
            Row::from(RecordRow {
                tenant_id: tenant.as_uuid(),
                id_column,
                id: *id,
                order_id: record.order_id,
                at_column,
                at: record.at,
            })
        })
        .collect()
}

impl OrderDetailTables {
    /// An order's header, as [`crate::header`] reads it from PostgreSQL. `None` when the tenant
    /// holds no header for the order.
    pub fn header(&self, tenant: TenantId, order_id: Uuid) -> Option<OrderDetailRow> {
        let header = self.headers.get(&(tenant, order_id))?;
        Some(OrderDetailRow {
            order_id,
            customer_id: header.customer_id,
            status: header.status,
            placed_utc: header.placed_utc,
            shipped_utc: header.shipped_utc,
            cancelled_utc: header.cancelled_utc,
            completed_utc: header.completed_utc,
            returned_utc: header.returned_utc,
            total: header
                .total
                .map(|(amount, currency)| Money::new(amount, currency)),
            shipping_address: header.shipping_address.clone(),
            last_updated_utc: header.last_updated_utc,
        })
    }

    /// An order's lines, by line id, as [`crate::lines`] reads them.
    pub fn lines(&self, tenant: TenantId, order_id: Uuid) -> Vec<OrderDetailLineRow> {
        self.lines
            .range((tenant, order_id, Uuid::nil())..=(tenant, order_id, Uuid::max()))
            .map(|((_, _, line_id), line)| OrderDetailLineRow {
                order_id,
                line_id: *line_id,
                sku: line.sku.clone(),
                quantity: line.quantity,
                unit_price: Money::new(line.unit_price_amount, line.unit_price_currency),
            })
            .collect()
    }

    /// An order's timeline, by position, as [`crate::timeline`] reads it: the tenant's entries
    /// alone, though the key leaves the tenant out.
    pub fn timeline(&self, tenant: TenantId, order_id: Uuid) -> Vec<OrderDetailTimelineRow> {
        self.timeline
            .range((order_id, i64::MIN)..=(order_id, i64::MAX))
            .filter(|(_, entry)| entry.tenant == tenant)
            .map(|((_, global_position), entry)| OrderDetailTimelineRow {
                order_id,
                global_position: *global_position,
                event_type: entry.event_type.to_owned(),
                occurred_utc: entry.occurred_utc,
                payload: entry.payload.clone(),
            })
            .collect()
    }
}
