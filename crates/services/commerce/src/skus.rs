//! One inventory per SKU in each tenant, claimed before the inventory is created (C#'s
//! `IInventorySkuRegistry`). Pattern from Chapter 9: uniqueness across aggregates belongs to the
//! write side.

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Mutex, MutexGuard};

use kernel::{BoxError, TenantId};
use uuid::Uuid;

/// What a claim found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SkuClaim {
    /// The SKU is this inventory's now: claimed by this call, or by an earlier attempt to create
    /// the same inventory, which a retry repeats safely.
    Claimed,
    /// Another inventory holds the SKU, or this inventory holds another SKU.
    Taken,
}

/// The registry failed to answer. Nothing about the SKU can be concluded from it.
#[derive(Debug, thiserror::Error)]
#[error("the SKU registry failed")]
pub struct SkuRegistryError(#[source] pub BoxError);

/// The claims that keep one inventory per SKU in each tenant.
///
/// A claim is never released, even when the creation that made it fails: its append may have
/// committed although the caller saw an error, and creating the same inventory again claims the
/// same SKU again.
pub trait SkuRegistry: Send + Sync {
    /// Claims the SKU, matched exactly as written, for the inventory.
    fn claim(
        &self,
        tenant: TenantId,
        inventory_id: Uuid,
        sku: &str,
    ) -> impl Future<Output = Result<SkuClaim, SkuRegistryError>> + Send;
}

/// The registry in memory, for tests and demos. It starts empty, so it serves an event store
/// that also starts empty.
#[derive(Debug, Default)]
pub struct InMemorySkuRegistry {
    claims: Mutex<Claims>,
}

/// The two unique keys of C#'s `write_side.inventory_sku_claims`.
#[derive(Debug, Default)]
struct Claims {
    by_sku: HashMap<(TenantId, String), Uuid>,
    by_inventory: HashMap<(TenantId, Uuid), String>,
}

impl InMemorySkuRegistry {
    fn claims(&self) -> Result<MutexGuard<'_, Claims>, SkuRegistryError> {
        self.claims
            .lock()
            .map_err(|_| SkuRegistryError("the in-memory SKU registry is poisoned".into()))
    }
}

impl SkuRegistry for InMemorySkuRegistry {
    async fn claim(
        &self,
        tenant: TenantId,
        inventory_id: Uuid,
        sku: &str,
    ) -> Result<SkuClaim, SkuRegistryError> {
        refuse_a_blank_sku(sku)?;
        let mut claims = self.claims()?;
        let sku_key = (tenant, sku.to_owned());
        if let Some(holder) = claims.by_sku.get(&sku_key) {
            return Ok(if *holder == inventory_id {
                SkuClaim::Claimed
            } else {
                SkuClaim::Taken
            });
        }
        if claims.by_inventory.contains_key(&(tenant, inventory_id)) {
            return Ok(SkuClaim::Taken);
        }
        claims.by_sku.insert(sku_key, inventory_id);
        claims
            .by_inventory
            .insert((tenant, inventory_id), sku.to_owned());
        Ok(SkuClaim::Claimed)
    }
}

/// The aggregate refuses a blank SKU before anything claims one, so a blank claim is a defect in
/// the caller, as C#'s guard treats it. `char::is_whitespace` and .NET's `char.IsWhiteSpace` both
/// test Unicode's `White_Space` set.
pub(crate) fn refuse_a_blank_sku(sku: &str) -> Result<(), SkuRegistryError> {
    if sku.chars().all(char::is_whitespace) {
        return Err(SkuRegistryError("a SKU to claim must not be blank".into()));
    }
    Ok(())
}
