//! The summary's tables in memory, for its specification and for tests of what reads it.

use std::collections::BTreeMap;

use kernel::{TenantId, Timestamp};
use projection::columns::{self, ColumnError};
use projection::{Notification, Row, Rows, Tables};
use shared_kernel::Money;
use uuid::Uuid;

use crate::projection::{CustomerSummaryChange, Placement};
use crate::query::CustomerSummaryRow;
use crate::row::{OrderRecordRow, SummaryRow};
use crate::{CUSTOMER_SUMMARY, CUSTOMER_SUMMARY_ORDERS};

/// The two tables, keyed as their primary keys are: by tenant, then by customer, and for an
/// order's record by the order too.
#[derive(Debug, Default)]
pub struct CustomerSummaryTables {
    summaries: BTreeMap<(TenantId, Uuid), Summary>,
    orders: BTreeMap<OrderKey, OrderRecord>,
}

// A record's key: tenant, customer, order.
type OrderKey = (TenantId, Uuid, Uuid);

// What a row stores, every value already through its column's rule.
#[derive(Debug)]
struct Summary {
    order_count: i32,
    lifetime_value: Money,
    last_order_utc: Timestamp,
    last_updated_utc: Timestamp,
}

#[derive(Clone, Copy, Debug)]
struct OrderRecord {
    total: Money,
    placed_utc: Timestamp,
}

impl Tables for CustomerSummaryTables {
    type Change = CustomerSummaryChange;

    fn write(
        &mut self,
        tenant: TenantId,
        change: &CustomerSummaryChange,
    ) -> Result<Option<Notification>, ColumnError> {
        match change {
            CustomerSummaryChange::Place {
                placement,
                last_updated_utc,
            } => self.place(tenant, placement, *last_updated_utc)?,
            CustomerSummaryChange::Cancel {
                order_id,
                last_updated_utc,
            } => self.cancel(tenant, *order_id, *last_updated_utc)?,
        }
        Ok(None)
    }

    fn rows(&self) -> Rows {
        let summaries = self
            .summaries
            .iter()
            .map(|((tenant, customer_id), summary)| {
                Row::from(SummaryRow {
                    tenant_id: tenant.as_uuid(),
                    customer_id: *customer_id,
                    order_count: summary.order_count,
                    lifetime_value_amount: summary.lifetime_value.amount().to_string(),
                    lifetime_value_currency: summary.lifetime_value.currency().to_string(),
                    last_order_utc: summary.last_order_utc,
                    last_updated_utc: summary.last_updated_utc,
                })
            })
            .collect();
        let orders = self
            .orders
            .iter()
            .map(|((tenant, customer_id, order_id), record)| {
                Row::from(OrderRecordRow {
                    tenant_id: tenant.as_uuid(),
                    customer_id: *customer_id,
                    order_id: *order_id,
                    total_amount: record.total.amount().to_string(),
                    total_currency: record.total.currency().to_string(),
                    placed_utc: record.placed_utc,
                })
            })
            .collect();
        Rows::from([
            (CUSTOMER_SUMMARY.to_owned(), summaries),
            (CUSTOMER_SUMMARY_ORDERS.to_owned(), orders),
        ])
    }
}

impl CustomerSummaryTables {
    // C# upserts the summary and then records the order, in one transaction. The summary's amount
    // column holds 24 integer digits and the record's 14, so an amount only the summary could
    // hold still fails the delivery. Every value is checked before anything is written. Each
    // operand of the sum is under 10^24, far inside what a decimal holds.
    fn place(
        &mut self,
        tenant: TenantId,
        placement: &Placement,
        last_updated_utc: Timestamp,
    ) -> Result<(), ColumnError> {
        let amount = columns::numeric_28_4(placement.total.amount())?;
        let placed_utc = columns::timestamptz(placement.placed_utc);
        let last_updated_utc = columns::timestamptz(last_updated_utc);
        let summary = match self.summaries.get(&(tenant, placement.customer_id)) {
            None => Summary {
                order_count: 1,
                lifetime_value: Money::new(amount, placement.total.currency()),
                last_order_utc: placed_utc,
                last_updated_utc,
            },
            // The summary keeps its first currency: C# adds every amount under it.
            Some(stored) => Summary {
                order_count: columns::integer_sum(stored.order_count, 1)?,
                lifetime_value: Money::new(
                    columns::numeric_28_4(stored.lifetime_value.amount() + amount)?,
                    stored.lifetime_value.currency(),
                ),
                last_order_utc: stored.last_order_utc.max(placed_utc),
                last_updated_utc,
            },
        };
        let recorded = Money::new(
            columns::numeric_18_4(placement.total.amount())?,
            placement.total.currency(),
        );
        self.summaries
            .insert((tenant, placement.customer_id), summary);
        self.orders
            .entry((tenant, placement.customer_id, placement.order_id))
            .or_insert(OrderRecord {
                total: recorded,
                placed_utc,
            });
        Ok(())
    }

    // C# finds the order's record by the order alone, nets it out of the customer's summary and
    // deletes it, leaving the last order's time where it was. A summary missing under a record
    // is left missing, as C#'s update then matches no row.
    fn cancel(
        &mut self,
        tenant: TenantId,
        order_id: Uuid,
        last_updated_utc: Timestamp,
    ) -> Result<(), ColumnError> {
        let Some((key, record)) = self.record_of(tenant, order_id) else {
            return Ok(());
        };
        let (_, customer_id, _) = key;
        if let Some(stored) = self.summaries.get(&(tenant, customer_id)) {
            let netted = Summary {
                order_count: columns::integer_sum(stored.order_count, -1)?,
                lifetime_value: Money::new(
                    columns::numeric_28_4(stored.lifetime_value.amount() - record.total.amount())?,
                    stored.lifetime_value.currency(),
                ),
                last_order_utc: stored.last_order_utc,
                last_updated_utc: columns::timestamptz(last_updated_utc),
            };
            self.summaries.insert((tenant, customer_id), netted);
        }
        self.orders.remove(&key);
        Ok(())
    }

    // The order's record in the tenant. Only a log that placed one order for two customers holds
    // two, and then the lowest customer id's is read, as the SQL reads it.
    fn record_of(&self, tenant: TenantId, order_id: Uuid) -> Option<(OrderKey, OrderRecord)> {
        self.orders
            .range((tenant, Uuid::nil(), Uuid::nil())..=(tenant, Uuid::max(), Uuid::max()))
            .find(|((_, _, recorded), _)| *recorded == order_id)
            .map(|(key, record)| (*key, *record))
    }
}

impl CustomerSummaryTables {
    /// A customer's summary in a tenant, as [`crate::summary_for`] reads it from PostgreSQL.
    pub fn summary_for(&self, tenant: TenantId, customer_id: Uuid) -> Option<CustomerSummaryRow> {
        self.summaries
            .get(&(tenant, customer_id))
            .map(|summary| CustomerSummaryRow {
                customer_id,
                order_count: summary.order_count,
                lifetime_value: summary.lifetime_value,
                last_order_utc: summary.last_order_utc,
                last_updated_utc: summary.last_updated_utc,
            })
    }
}
