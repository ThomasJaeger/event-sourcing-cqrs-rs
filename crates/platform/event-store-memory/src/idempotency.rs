//! Claims and completions held in memory, with the C# statements' answers.

use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard};

use kernel::{CommandClaim, CommandKey, IdempotencyStore, IdempotencyStoreError, TenantId};

/// An idempotency store held in memory, behind the same port as the PostgreSQL one. Tests and
/// demos compose it; it forgets every key when the process ends.
#[derive(Debug, Default)]
pub struct InMemoryIdempotencyStore {
    keys: Mutex<Keys>,
}

#[derive(Debug, Default)]
struct Keys {
    /// `command_intents`: the fingerprint each claimed key is bound to.
    claims: HashMap<(TenantId, String), Option<String>>,
    /// `command_idempotency`: the command type each completed key ran.
    completions: HashMap<(TenantId, String), String>,
}

impl InMemoryIdempotencyStore {
    fn lock(&self) -> Result<MutexGuard<'_, Keys>, IdempotencyStoreError> {
        self.keys.lock().map_err(|_| {
            IdempotencyStoreError("the in-memory idempotency store's lock is poisoned".into())
        })
    }
}

impl IdempotencyStore for InMemoryIdempotencyStore {
    // The first claim binds the key, to no fingerprint when the key completed before any claim,
    // and every claim answers with that binding.
    async fn claim(
        &self,
        tenant: TenantId,
        key: &CommandKey,
        fingerprint: &str,
    ) -> Result<CommandClaim, IdempotencyStoreError> {
        let mut keys = self.lock()?;
        let id = (tenant, key.as_str().to_owned());
        let completed = keys.completions.contains_key(&id);
        let bound = keys
            .claims
            .entry(id)
            .or_insert_with(|| (!completed).then(|| fingerprint.to_owned()))
            .clone();
        Ok(CommandClaim {
            fingerprint: bound,
            completed,
        })
    }

    async fn record_completion(
        &self,
        tenant: TenantId,
        key: &CommandKey,
        command_type: &str,
    ) -> Result<bool, IdempotencyStoreError> {
        let mut keys = self.lock()?;
        let id = (tenant, key.as_str().to_owned());
        if keys.completions.contains_key(&id) {
            return Ok(false);
        }
        keys.completions.insert(id, command_type.to_owned());
        Ok(true)
    }
}
