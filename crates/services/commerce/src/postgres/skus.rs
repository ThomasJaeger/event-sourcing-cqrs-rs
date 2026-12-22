//! The SKU registry in PostgreSQL: C#'s `PostgresInventorySkuRegistry`, its statements on the
//! shared `write_side.inventory_sku_claims` (migration 0029). Pattern from Chapter 9.

use std::future::Future;

use event_store_postgres::PostgresEventStore;
use fulfillment::{InventoryCreated, InventoryEvent};
use kernel::{EventCodec, EventPayload, EventStore, ReadError, RecordedEvent, TenantId};
use sqlx::Connection as _;
use sqlx::postgres::{PgConnection, PgPool};
use uuid::Uuid;

use crate::skus::{SkuClaim, SkuRegistry, SkuRegistryError, refuse_a_blank_sku};

/// How many events one read of the log takes while the registry fills itself from history.
const BACKFILL_PAGE: u32 = 500;

const STATE: &str =
    "SELECT initialized FROM write_side.inventory_sku_registry_state WHERE singleton = TRUE";

const STATE_FOR_UPDATE: &str = "SELECT initialized FROM write_side.inventory_sku_registry_state \
     WHERE singleton = TRUE FOR UPDATE";

/// The registry on the shared `write_side` schema, which a projection rebuild never clears.
///
/// Its first claim in a database claims every inventory the log already holds, so a SKU created
/// before the registry existed is taken all the same, without waiting for a projection. `L` says
/// where that log is: in the registry's own database, or in another store.
#[derive(Clone, Debug)]
pub struct PostgresSkuRegistry<L = SameDatabase> {
    pool: PgPool,
    log: L,
}

/// The log a registry fills itself from.
pub trait HistoricLog: Send + Sync + 'static {
    /// The aggregate events after `after`, oldest first. `transaction` is the one the registry
    /// holds its state row on.
    fn read_after(
        &self,
        transaction: &mut PgConnection,
        after: i64,
        max_count: u32,
    ) -> impl Future<Output = Result<Vec<RecordedEvent>, ReadError>> + Send;
}

/// The log is in the registry's database, and is read on the transaction that holds the state
/// row. C# reads it on a second connection; with every connection of a pool held by a first claim
/// waiting on that row, the backfill would wait for one until the pool gave up.
#[derive(Clone, Copy, Debug)]
pub struct SameDatabase;

/// The log is in an event store on another database. That store has connections of its own, and
/// nothing that waits for the registry holds one, so the backfill always gets to read.
#[derive(Clone, Debug)]
pub struct AnotherStore<S>(pub S);

impl HistoricLog for SameDatabase {
    async fn read_after(
        &self,
        transaction: &mut PgConnection,
        after: i64,
        max_count: u32,
    ) -> Result<Vec<RecordedEvent>, ReadError> {
        PostgresEventStore::read_all_on(transaction, after, max_count).await
    }
}

impl<S: EventStore + 'static> HistoricLog for AnotherStore<S> {
    async fn read_after(
        &self,
        _transaction: &mut PgConnection,
        after: i64,
        max_count: u32,
    ) -> Result<Vec<RecordedEvent>, ReadError> {
        self.0.read_all(after, max_count).await
    }
}

/// The log holds two inventories for one SKU, or one inventory under two SKUs, in one tenant, so
/// the registry cannot start: C#'s `InventorySkuRegistryInitializationException`. The backfill
/// keeps nothing it claimed, and every creation fails until an operator resolves the conflict.
#[derive(Debug, thiserror::Error)]
#[error(
    "Historical inventory has conflicting SKU or inventory-id mappings. Resolve those conflicts \
     before enabling inventory creation. SKU '{sku}' or inventory id '{inventory_id}' is already \
     assigned to another inventory mapping in tenant {tenant}."
)]
pub struct ConflictingHistory {
    pub tenant: TenantId,
    pub inventory_id: Uuid,
    pub sku: String,
}

impl PostgresSkuRegistry {
    /// The registry beside an event store in the same database.
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            log: SameDatabase,
        }
    }
}

impl<S: EventStore> PostgresSkuRegistry<AnotherStore<S>> {
    /// The registry of a deployment whose events are in `store`, on another database.
    pub fn over(pool: PgPool, store: S) -> Self {
        Self {
            pool,
            log: AnotherStore(store),
        }
    }
}

impl<L: HistoricLog> SkuRegistry for PostgresSkuRegistry<L> {
    async fn claim(
        &self,
        tenant: TenantId,
        inventory_id: Uuid,
        sku: &str,
    ) -> Result<SkuClaim, SkuRegistryError> {
        refuse_a_blank_sku(sku)?;
        let mut connection = self.pool.acquire().await.map_err(failed)?;
        ensure_initialized(&mut connection, &self.log).await?;
        claim_row(&mut connection, tenant, inventory_id, sku).await
    }
}

/// Claims every inventory the log holds, once per database. Every claim reads the state row
/// first, and the first backfill holds it `FOR UPDATE`, so no claim races a backfill half done
/// and two hosts never backfill together. The backfill commits on its own, so a claim refused
/// after it neither undoes it nor sends the next claim through history again.
async fn ensure_initialized(
    connection: &mut PgConnection,
    log: &impl HistoricLog,
) -> Result<(), SkuRegistryError> {
    if initialized(connection, STATE).await? {
        return Ok(());
    }
    let mut transaction = connection.begin().await.map_err(failed)?;
    if !initialized(&mut transaction, STATE_FOR_UPDATE).await? {
        backfill(&mut transaction, log).await?;
        sqlx::query("UPDATE write_side.inventory_sku_registry_state SET initialized = TRUE")
            .execute(&mut *transaction)
            .await
            .map_err(failed)?;
    }
    transaction.commit().await.map_err(failed)
}

async fn backfill(
    transaction: &mut PgConnection,
    log: &impl HistoricLog,
) -> Result<(), SkuRegistryError> {
    let mut after = 0;
    loop {
        let page = log
            .read_after(transaction, after, BACKFILL_PAGE)
            .await
            .map_err(|error| SkuRegistryError(Box::new(error)))?;
        let Some(last) = page.last() else {
            return Ok(());
        };
        after = last.global_position;
        for event in page
            .iter()
            .filter(|event| event.event_type == InventoryCreated::EVENT_TYPE)
        {
            let tenant = event.metadata.tenant;
            let created = inventory_created(event)?;
            let claim = claim_row(transaction, tenant, created.inventory_id, &created.sku).await?;
            if claim == SkuClaim::Taken {
                return Err(SkuRegistryError(Box::new(ConflictingHistory {
                    tenant,
                    inventory_id: created.inventory_id,
                    sku: created.sku,
                })));
            }
        }
    }
}

/// Reads an `InventoryCreated` through the Inventory's own codec, so an older stored shape
/// arrives upcast.
fn inventory_created(event: &RecordedEvent) -> Result<InventoryCreated, SkuRegistryError> {
    match InventoryEvent::decode(&event.event_type, event.event_version, &event.payload) {
        Ok(InventoryEvent::InventoryCreated(created)) => Ok(created),
        Ok(other) => Err(SkuRegistryError(
            format!(
                "event {} at position {} decoded as {}",
                event.event_type,
                event.global_position,
                other.event_type()
            )
            .into(),
        )),
        Err(error) => Err(SkuRegistryError(Box::new(error))),
    }
}

/// C#'s claim: insert the pair, and when either key is held already, answer whether this very
/// pair holds it.
async fn claim_row(
    connection: &mut PgConnection,
    tenant: TenantId,
    inventory_id: Uuid,
    sku: &str,
) -> Result<SkuClaim, SkuRegistryError> {
    let inserted = sqlx::query(
        "INSERT INTO write_side.inventory_sku_claims (tenant_id, inventory_id, sku) \
         VALUES ($1, $2, $3) ON CONFLICT DO NOTHING",
    )
    .bind(tenant.as_uuid())
    .bind(inventory_id)
    .bind(sku)
    .execute(&mut *connection)
    .await
    .map_err(failed)?
    .rows_affected();
    if inserted == 1 {
        return Ok(SkuClaim::Claimed);
    }
    let same_pair: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM write_side.inventory_sku_claims \
         WHERE tenant_id = $1 AND inventory_id = $2 AND sku = $3)",
    )
    .bind(tenant.as_uuid())
    .bind(inventory_id)
    .bind(sku)
    .fetch_one(&mut *connection)
    .await
    .map_err(failed)?;
    Ok(if same_pair {
        SkuClaim::Claimed
    } else {
        SkuClaim::Taken
    })
}

async fn initialized(
    connection: &mut PgConnection,
    sql: &'static str,
) -> Result<bool, SkuRegistryError> {
    sqlx::query_scalar(sql)
        .fetch_optional(connection)
        .await
        .map_err(failed)?
        .ok_or_else(|| {
            SkuRegistryError("Inventory SKU registry state has not been provisioned.".into())
        })
}

fn failed(error: sqlx::Error) -> SkuRegistryError {
    SkuRegistryError(Box::new(error))
}
