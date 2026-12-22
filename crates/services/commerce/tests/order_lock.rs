//! The order lock against C#'s. `WorkflowLockKeys.json` holds identities and keys C#'s
//! `PostgresWorkflowLock` computed; the same order takes the same advisory lock in both editions,
//! so a C# host and a Rust host sharing a database exclude each other (ADR 0008).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use commerce::OrderLock;
use kernel::TenantId;
use serde::Deserialize;
use uuid::Uuid;

#[derive(Debug, Deserialize)]
struct Entry {
    tenant: Uuid,
    order_id: Uuid,
    identity: String,
    key: i64,
}

#[test]
fn every_order_takes_the_key_csharp_takes() {
    let text = std::fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../../fixtures/wire/csharp/WorkflowLockKeys.json"
    ))
    .unwrap();
    let entries: Vec<Entry> = serde_json::from_str(&text).unwrap();
    assert!(entries.len() >= 3, "{} entries", entries.len());

    for entry in &entries {
        let lock = OrderLock::new(TenantId::new(entry.tenant).unwrap(), entry.order_id);

        assert_eq!(lock.identity(), entry.identity, "{entry:?}");
        assert_eq!(lock.key(), entry.key, "{entry:?}");
    }
    // A sign the eight bytes are read big-endian and signed, as C# reads them.
    assert!(entries.iter().any(|entry| entry.key < 0));
}
