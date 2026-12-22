//! The order list's tables in memory, for its specification and for tests of what reads it.

use std::collections::BTreeMap;

use fulfillment::ShipmentReturned;
use kernel::{EventPayload, TenantId, Timestamp};
use projection::columns::{self, ColumnError};
use projection::{Notification, Row, Rows, Tables};
use sales::{OrderPlaced, OrderStatus};
use shared_kernel::{Currency, Decimal, Money};
use uuid::Uuid;

use crate::page::{self, OrderListRow};
use crate::projection::{ListedOrder, Milestone, OrderListChange};
use crate::row::{OrderRow, ShipmentRow};
use crate::{ORDER_LIST, ORDER_LIST_SHIPMENTS};

/// The two tables, keyed as their primary keys are: by tenant, then by order or shipment.
#[derive(Debug, Default)]
pub struct OrderListTables {
    orders: BTreeMap<(TenantId, Uuid), Order>,
    shipments: BTreeMap<(TenantId, Uuid), Shipment>,
}

// What a row stores, every value already through its column's rule.
#[derive(Debug)]
struct Order {
    customer_id: Uuid,
    status: OrderStatus,
    total_amount: Decimal,
    total_currency: Currency,
    placed_utc: Timestamp,
    last_updated_utc: Timestamp,
    is_returned: bool,
    returned_utc: Option<Timestamp>,
}

#[derive(Debug)]
struct Shipment {
    order_id: Uuid,
    scheduled_utc: Timestamp,
}

impl Tables for OrderListTables {
    type Change = OrderListChange;

    fn write(
        &mut self,
        tenant: TenantId,
        change: &OrderListChange,
    ) -> Result<Option<Notification>, ColumnError> {
        match change {
            OrderListChange::List(order) => self.list(tenant, order),
            OrderListChange::Reach {
                order_id,
                milestone,
                last_updated_utc,
            } => Ok(self.reach(tenant, *order_id, *milestone, *last_updated_utc)),
            OrderListChange::RecordShipment {
                shipment_id,
                order_id,
                scheduled_utc,
            } => {
                self.shipments
                    .entry((tenant, *shipment_id))
                    .or_insert_with(|| Shipment {
                        order_id: *order_id,
                        scheduled_utc: columns::timestamptz(*scheduled_utc),
                    });
                Ok(None)
            }
            OrderListChange::MarkReturned {
                shipment_id,
                returned_utc,
                last_updated_utc,
            } => Ok(self.mark_returned(tenant, *shipment_id, *returned_utc, *last_updated_utc)),
        }
    }

    fn rows(&self) -> Rows {
        let orders = self
            .orders
            .iter()
            .map(|((tenant, order_id), order)| {
                Row::from(OrderRow {
                    tenant_id: tenant.as_uuid(),
                    order_id: *order_id,
                    customer_id: order.customer_id,
                    status: order.status.to_string(),
                    total_amount: order.total_amount.to_string(),
                    total_currency: order.total_currency.to_string(),
                    placed_utc: order.placed_utc,
                    last_updated_utc: order.last_updated_utc,
                    is_returned: order.is_returned,
                    returned_utc: order.returned_utc,
                })
            })
            .collect();
        let shipments = self
            .shipments
            .iter()
            .map(|((tenant, shipment_id), shipment)| {
                Row::from(ShipmentRow {
                    tenant_id: tenant.as_uuid(),
                    shipment_id: *shipment_id,
                    order_id: shipment.order_id,
                    scheduled_utc: shipment.scheduled_utc,
                })
            })
            .collect();
        Rows::from([
            (ORDER_LIST.to_owned(), orders),
            (ORDER_LIST_SHIPMENTS.to_owned(), shipments),
        ])
    }
}

impl OrderListTables {
    fn list(
        &mut self,
        tenant: TenantId,
        order: &ListedOrder,
    ) -> Result<Option<Notification>, ColumnError> {
        // PostgreSQL fits every value to its column before it looks for a conflicting row, so a
        // total the column cannot hold fails even for an order already listed.
        let total_amount = columns::numeric_18_4(order.total.amount())?;
        self.orders
            .entry((tenant, order.order_id))
            .or_insert_with(|| Order {
                customer_id: order.customer_id,
                status: OrderStatus::Placed,
                total_amount,
                total_currency: order.total.currency(),
                placed_utc: columns::timestamptz(order.placed_utc),
                last_updated_utc: columns::timestamptz(order.last_updated_utc),
                is_returned: false,
                returned_utc: None,
            });
        Ok(Some(Notification {
            resource_id: order.customer_id.to_string(),
            event_name: OrderPlaced::EVENT_TYPE,
        }))
    }

    fn reach(
        &mut self,
        tenant: TenantId,
        order_id: Uuid,
        milestone: Milestone,
        last_updated_utc: Timestamp,
    ) -> Option<Notification> {
        let order = self.orders.get_mut(&(tenant, order_id))?;
        order.status = milestone.status();
        order.last_updated_utc = columns::timestamptz(last_updated_utc);
        Some(Notification {
            resource_id: order.customer_id.to_string(),
            event_name: milestone.event_type(),
        })
    }

    fn mark_returned(
        &mut self,
        tenant: TenantId,
        shipment_id: Uuid,
        returned_utc: Timestamp,
        last_updated_utc: Timestamp,
    ) -> Option<Notification> {
        let order_id = self.shipments.get(&(tenant, shipment_id))?.order_id;
        let order = self.orders.get_mut(&(tenant, order_id))?;
        order.is_returned = true;
        order.returned_utc = Some(columns::timestamptz(returned_utc));
        order.last_updated_utc = columns::timestamptz(last_updated_utc);
        Some(Notification {
            resource_id: order.customer_id.to_string(),
            event_name: ShipmentReturned::EVENT_TYPE,
        })
    }
}

impl OrderListTables {
    /// A page of a tenant's orders, newest first, as [`crate::page`] reads it from PostgreSQL:
    /// the same clamp and the same order.
    pub fn page(&self, tenant: TenantId, offset: i32, limit: i32) -> Vec<OrderListRow> {
        let Some((offset, limit)) = page::bounds(offset, limit) else {
            return Vec::new();
        };
        let mut rows: Vec<OrderListRow> = self
            .orders
            .iter()
            .filter(|((holder, _), _)| *holder == tenant)
            .map(|((_, order_id), order)| OrderListRow {
                order_id: *order_id,
                customer_id: order.customer_id,
                status: order.status,
                total: Money::new(order.total_amount, order.total_currency),
                placed_utc: order.placed_utc,
                last_updated_utc: order.last_updated_utc,
                is_returned: order.is_returned,
                returned_utc: order.returned_utc,
            })
            .collect();
        rows.sort_by(page::newest_first);
        rows.into_iter()
            .skip(offset as usize)
            .take(limit as usize)
            .collect()
    }
}
