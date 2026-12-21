//! Event metadata written by the C# implementation reads in Rust and writes back unchanged
//! (ADR 0001). The fixtures are generated from the C# `EventMetadata` record.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use std::path::PathBuf;

use kernel::{EventMetadata, TenantId, Timestamp};
use serde_json::Value;

fn read_fixture(file: &str) -> String {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../../fixtures/wire/csharp")
        .join(file);
    std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display()))
}

fn round_trip(file: &str) -> EventMetadata {
    let csharp = read_fixture(file);
    let metadata: EventMetadata = serde_json::from_str(&csharp).unwrap();
    let rust = serde_json::to_string(&metadata).unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&rust).unwrap(),
        serde_json::from_str::<Value>(&csharp).unwrap(),
        "{file}"
    );
    metadata
}

#[test]
fn full_metadata_round_trips_with_its_tenant_receipt_and_fingerprint() {
    let metadata = round_trip("EventMetadata.full.json");
    assert_ne!(metadata.tenant, TenantId::DEFAULT);
    assert_eq!(metadata.idempotency_key.as_deref(), Some("place-order-42"));
    assert_eq!(metadata.command_fingerprint.as_deref(), Some("3f1a9c0e"));
    assert_eq!(
        metadata.occurred_utc,
        Timestamp::parse("2026-03-14T09:30:05.1234567Z").unwrap()
    );
}

#[test]
fn minimal_metadata_round_trips_with_a_null_key_and_no_fingerprint() {
    let metadata = round_trip("EventMetadata.minimal.json");
    assert_eq!(metadata.tenant, TenantId::DEFAULT);
    assert_eq!(metadata.idempotency_key, None);
    assert_eq!(metadata.command_fingerprint, None);
}
