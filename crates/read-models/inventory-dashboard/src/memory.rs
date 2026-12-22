//! The dashboard's tables in memory, for its specification and for tests of what reads it.

use std::collections::BTreeMap;

use fulfillment::{InventoryAdjusted, InventoryCreated, InventoryReleased, InventoryReserved};
use kernel::{EventPayload, TenantId, Timestamp};
use projection::columns::{self, ColumnError};
use projection::{Notification, Row, Rows, Tables};
use uuid::Uuid;

use crate::projection::{InventoryDashboardChange, ReservedLine, changed_by};
use crate::query::InventoryDashboardRow;
use crate::row::{DashboardRow, ReservationRow};
use crate::{INVENTORY_DASHBOARD, INVENTORY_RESERVATIONS};

/// The two tables, keyed as their primary keys are: by tenant, then by inventory or by the
/// reserved line.
#[derive(Debug, Default)]
pub struct InventoryDashboardTables {
    inventories: BTreeMap<(TenantId, Uuid), Stock>,
    reservations: BTreeMap<(TenantId, ReservedLine), Reservation>,
}

// What a row stores, every value already through its column's rule.
#[derive(Debug)]
struct Stock {
    sku: String,
    on_hand_quantity: i32,
    reserved_quantity: i32,
    last_updated_utc: Timestamp,
}

#[derive(Debug)]
struct Reservation {
    quantity: i32,
    reserved_utc: Timestamp,
}

impl Tables for InventoryDashboardTables {
    type Change = InventoryDashboardChange;

    fn write(
        &mut self,
        tenant: TenantId,
        change: &InventoryDashboardChange,
    ) -> Result<Option<Notification>, ColumnError> {
        match change {
            InventoryDashboardChange::List {
                inventory_id,
                sku,
                last_updated_utc,
            } => Ok(self.list(tenant, *inventory_id, sku, *last_updated_utc)),
            InventoryDashboardChange::Adjust {
                inventory_id,
                delta,
                last_updated_utc,
            } => self.adjust(tenant, *inventory_id, *delta, *last_updated_utc),
            InventoryDashboardChange::Reserve {
                line,
                quantity,
                reserved_utc,
                last_updated_utc,
            } => self.reserve(tenant, *line, *quantity, *reserved_utc, *last_updated_utc),
            InventoryDashboardChange::Release {
                line,
                last_updated_utc,
            } => self.release(tenant, *line, *last_updated_utc),
        }
    }

    fn rows(&self) -> Rows {
        let inventories = self
            .inventories
            .iter()
            .map(|((tenant, inventory_id), stock)| {
                Row::from(DashboardRow {
                    tenant_id: tenant.as_uuid(),
                    inventory_id: *inventory_id,
                    sku: stock.sku.clone(),
                    on_hand_quantity: stock.on_hand_quantity,
                    reserved_quantity: stock.reserved_quantity,
                    last_updated_utc: stock.last_updated_utc,
                })
            })
            .collect();
        let reservations = self
            .reservations
            .iter()
            .map(|((tenant, line), reservation)| {
                Row::from(ReservationRow {
                    tenant_id: tenant.as_uuid(),
                    inventory_id: line.inventory_id,
                    order_id: line.order_id,
                    line_id: line.line_id,
                    quantity: reservation.quantity,
                    reserved_utc: reservation.reserved_utc,
                })
            })
            .collect();
        Rows::from([
            (INVENTORY_DASHBOARD.to_owned(), inventories),
            (INVENTORY_RESERVATIONS.to_owned(), reservations),
        ])
    }
}

impl InventoryDashboardTables {
    // C#'s insert names no conflict target, so it gives way to either key: the inventory's, or
    // the tenant's SKU already held by another inventory. A SKU matches by its bytes, as the
    // unique constraint compares it under a deterministic collation.
    fn list(
        &mut self,
        tenant: TenantId,
        inventory_id: Uuid,
        sku: &str,
        last_updated_utc: Timestamp,
    ) -> Option<Notification> {
        let listed = self.inventories.contains_key(&(tenant, inventory_id))
            || self.tenant_stock(tenant).any(|(_, stock)| stock.sku == sku);
        if !listed {
            self.inventories.insert(
                (tenant, inventory_id),
                Stock {
                    sku: sku.to_owned(),
                    on_hand_quantity: 0,
                    reserved_quantity: 0,
                    last_updated_utc: columns::timestamptz(last_updated_utc),
                },
            );
        }
        Some(changed_by(InventoryCreated::EVENT_TYPE))
    }

    fn adjust(
        &mut self,
        tenant: TenantId,
        inventory_id: Uuid,
        delta: i32,
        last_updated_utc: Timestamp,
    ) -> Result<Option<Notification>, ColumnError> {
        let Some(stock) = self.inventories.get_mut(&(tenant, inventory_id)) else {
            return Ok(None);
        };
        stock.on_hand_quantity = columns::integer_sum(stock.on_hand_quantity, delta)?;
        stock.last_updated_utc = columns::timestamptz(last_updated_utc);
        Ok(Some(changed_by(InventoryAdjusted::EVENT_TYPE)))
    }

    // C# adds to the stock reserved before it records the line, in one transaction, so a sum the
    // column cannot hold records nothing.
    fn reserve(
        &mut self,
        tenant: TenantId,
        line: ReservedLine,
        quantity: i32,
        reserved_utc: Timestamp,
        last_updated_utc: Timestamp,
    ) -> Result<Option<Notification>, ColumnError> {
        let reserved = self.reserved_after(tenant, line.inventory_id, quantity)?;
        self.reservations
            .entry((tenant, line))
            .or_insert_with(|| Reservation {
                quantity,
                reserved_utc: columns::timestamptz(reserved_utc),
            });
        Ok(self.hold(
            tenant,
            line.inventory_id,
            reserved,
            last_updated_utc,
            InventoryReserved::EVENT_TYPE,
        ))
    }

    // C# negates the recorded quantity unchecked, so the least integer stays itself, and the
    // column then takes it as it takes C#'s: refused against reserved stock below zero, stored
    // against none. A record found is deleted whether or not its inventory is listed.
    fn release(
        &mut self,
        tenant: TenantId,
        line: ReservedLine,
        last_updated_utc: Timestamp,
    ) -> Result<Option<Notification>, ColumnError> {
        let Some(reservation) = self.reservations.get(&(tenant, line)) else {
            return Ok(None);
        };
        let reserved = self.reserved_after(
            tenant,
            line.inventory_id,
            reservation.quantity.wrapping_neg(),
        )?;
        self.reservations.remove(&(tenant, line));
        Ok(self.hold(
            tenant,
            line.inventory_id,
            reserved,
            last_updated_utc,
            InventoryReleased::EVENT_TYPE,
        ))
    }

    // What a listed inventory's stock reserved becomes after `delta`, checked before anything
    // changes. `None` for an inventory the tenant does not list.
    fn reserved_after(
        &self,
        tenant: TenantId,
        inventory_id: Uuid,
        delta: i32,
    ) -> Result<Option<i32>, ColumnError> {
        self.inventories
            .get(&(tenant, inventory_id))
            .map(|stock| columns::integer_sum(stock.reserved_quantity, delta))
            .transpose()
    }

    // Stores the stock reserved that `reserved_after` checked, and tells the readers. An
    // inventory the tenant does not list has nothing to store and tells nobody.
    fn hold(
        &mut self,
        tenant: TenantId,
        inventory_id: Uuid,
        reserved: Option<i32>,
        last_updated_utc: Timestamp,
        event_name: &'static str,
    ) -> Option<Notification> {
        let reserved = reserved?;
        let stock = self.inventories.get_mut(&(tenant, inventory_id))?;
        stock.reserved_quantity = reserved;
        stock.last_updated_utc = columns::timestamptz(last_updated_utc);
        Some(changed_by(event_name))
    }

    fn tenant_stock(&self, tenant: TenantId) -> impl Iterator<Item = (&Uuid, &Stock)> {
        self.inventories
            .range((tenant, Uuid::nil())..=(tenant, Uuid::max()))
            .map(|((_, inventory_id), stock)| (inventory_id, stock))
    }
}

impl InventoryDashboardTables {
    /// Every SKU a tenant lists, as [`crate::all`] reads them from PostgreSQL, ordered by the
    /// SKU's bytes. PostgreSQL orders them by the database's collation, which the "C" collation
    /// matches and a linguistic one may not (ADR 0011).
    pub fn all(&self, tenant: TenantId) -> Vec<InventoryDashboardRow> {
        let mut rows: Vec<InventoryDashboardRow> = self
            .tenant_stock(tenant)
            .map(|(inventory_id, stock)| dashboard_row(*inventory_id, stock))
            .collect();
        rows.sort_by(|a, b| a.sku.cmp(&b.sku));
        rows
    }

    /// The row that lists a SKU in a tenant, matched exactly as written, as [`crate::by_sku`]
    /// reads it from PostgreSQL.
    pub fn by_sku(&self, tenant: TenantId, sku: &str) -> Option<InventoryDashboardRow> {
        self.tenant_stock(tenant)
            .find(|(_, stock)| stock.sku == sku)
            .map(|(inventory_id, stock)| dashboard_row(*inventory_id, stock))
    }
}

fn dashboard_row(inventory_id: Uuid, stock: &Stock) -> InventoryDashboardRow {
    InventoryDashboardRow {
        inventory_id,
        sku: stock.sku.clone(),
        on_hand_quantity: stock.on_hand_quantity,
        reserved_quantity: stock.reserved_quantity,
        last_updated_utc: stock.last_updated_utc,
    }
}
