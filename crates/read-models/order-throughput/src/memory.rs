//! The meter's table in memory, for its specification and for tests of what reads it.

use std::collections::BTreeMap;

use kernel::{TenantId, Timestamp};
use projection::columns::ColumnError;
use projection::{Notification, Row, Rows, Tables};

use crate::ORDER_THROUGHPUT;
use crate::projection::OrderThroughputChange;
use crate::query::OrderThroughputRow;
use crate::row::BucketRow;

/// The table, keyed as its primary key is: by tenant, then by second. A whole second is a whole
/// number of microseconds, so the column stores each key exactly as it is.
#[derive(Debug, Default)]
pub struct OrderThroughputTables {
    buckets: BTreeMap<(TenantId, Timestamp), i64>,
}

impl Tables for OrderThroughputTables {
    type Change = OrderThroughputChange;

    // C# counts, then computes where the window starts and prunes, in a transaction that keeps
    // neither when the computation throws. Computing it first leaves the table as it was.
    fn write(
        &mut self,
        tenant: TenantId,
        change: &OrderThroughputChange,
    ) -> Result<Option<Notification>, ColumnError> {
        let first_kept = change.first_kept_second()?;
        // A count never passes i64::MAX: each one is a delivery, and the checkpoint admits each
        // positive position once.
        *self.buckets.entry((tenant, change.second)).or_insert(0) += 1;
        let pruned: Vec<_> = self
            .buckets
            .range((tenant, Timestamp::MIN)..(tenant, first_kept))
            .map(|(key, _)| *key)
            .collect();
        for key in pruned {
            self.buckets.remove(&key);
        }
        Ok(Some(change.notification()))
    }

    fn rows(&self) -> Rows {
        let rows = self
            .buckets
            .iter()
            .map(|((tenant, second), count)| {
                Row::from(BucketRow {
                    tenant_id: tenant.as_uuid(),
                    second_utc: *second,
                    count: *count,
                })
            })
            .collect();
        Rows::from([(ORDER_THROUGHPUT.to_owned(), rows)])
    }
}

impl OrderThroughputTables {
    /// A tenant's buckets in the order of their seconds, as [`crate::buckets`] reads them from
    /// PostgreSQL.
    pub fn buckets(&self, tenant: TenantId) -> Vec<OrderThroughputRow> {
        self.buckets
            .range((tenant, Timestamp::MIN)..=(tenant, Timestamp::MAX))
            .map(|((_, second), count)| OrderThroughputRow {
                second_utc: *second,
                count: *count,
            })
            .collect()
    }
}
