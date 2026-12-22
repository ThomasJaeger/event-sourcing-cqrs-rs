//! The lock every step of one order's workflow runs under (ADR 0008).

use kernel::TenantId;
use sha2::{Digest, Sha256};
use uuid::Uuid;

/// One order's workflow lock. The commands that name the order, the deliveries to its
/// fulfillment workflow and that workflow's timeouts all take it, so no two of them interleave:
/// a cancellation cannot slip between a dispatch's check and its append (`model.md`,
/// hotspot 12).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct OrderLock {
    tenant: TenantId,
    order_id: Uuid,
}

impl OrderLock {
    pub fn new(tenant: TenantId, order_id: Uuid) -> Self {
        Self { tenant, order_id }
    }

    pub fn order_id(&self) -> Uuid {
        self.order_id
    }

    /// The text C# names the lock by: `order-workflow:{tenant:N}:{order:N}`.
    pub fn identity(&self) -> String {
        format!(
            "order-workflow:{}:{}",
            self.tenant.as_uuid().simple(),
            self.order_id.simple()
        )
    }

    /// The advisory lock key: the first eight bytes of the identity's SHA-256, read big-endian,
    /// as C# reads them. Both editions take the same key, so they exclude each other.
    pub fn key(&self) -> i64 {
        let digest: [u8; 32] = Sha256::digest(self.identity().as_bytes()).into();
        let [b0, b1, b2, b3, b4, b5, b6, b7, ..] = digest;
        i64::from_be_bytes([b0, b1, b2, b3, b4, b5, b6, b7])
    }
}
