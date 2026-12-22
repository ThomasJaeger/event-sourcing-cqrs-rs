//! The payment lookup in memory, for its specification and for tests of what reads it.

use std::collections::BTreeMap;

use kernel::TenantId;
use projection::columns::ColumnError;
use projection::{Notification, Row, Rows, Tables};
use uuid::Uuid;

use crate::ORDER_ID_TO_PAYMENT_ID;
use crate::projection::PaymentMapping;
use crate::row::PaymentRow;

/// The table, keyed as its primary key is: by tenant, then by order.
#[derive(Debug, Default)]
pub struct OrderIdToPaymentIdTables {
    payments: BTreeMap<(TenantId, Uuid), Uuid>,
}

impl OrderIdToPaymentIdTables {
    /// The payment authorized for an order in a tenant, as [`crate::payment_for`] answers it from
    /// PostgreSQL.
    pub fn payment_for(&self, tenant: TenantId, order_id: Uuid) -> Option<Uuid> {
        self.payments.get(&(tenant, order_id)).copied()
    }
}

impl Tables for OrderIdToPaymentIdTables {
    type Change = PaymentMapping;

    fn write(
        &mut self,
        tenant: TenantId,
        mapping: &PaymentMapping,
    ) -> Result<Option<Notification>, ColumnError> {
        self.payments
            .entry((tenant, mapping.order_id))
            .or_insert(mapping.payment_id);
        Ok(None)
    }

    fn rows(&self) -> Rows {
        let rows = self
            .payments
            .iter()
            .map(|((tenant, order_id), payment_id)| {
                Row::from(PaymentRow {
                    tenant_id: tenant.as_uuid(),
                    order_id: *order_id,
                    payment_id: *payment_id,
                })
            })
            .collect();
        Rows::from([(ORDER_ID_TO_PAYMENT_ID.to_owned(), rows)])
    }
}
