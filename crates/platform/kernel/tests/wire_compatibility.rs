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
    // A store that keeps JSON as text holds C#'s bytes exactly.
    assert_eq!(kernel::as_system_text_json(&rust), csharp, "{file}");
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

#[test]
fn json_text_escapes_every_kind_of_character_as_system_text_json_does() {
    // The string tools/csharp-wire-fixtures builds: every code point through U+00FF, then one from
    // each UTF-8 width, the separators, a byte-order mark, the replacement character, two
    // noncharacters and the last code point.
    let mut text: String = (0..=0xFF_u32).filter_map(char::from_u32).collect();
    for code_point in [
        0x0100, 0x07FF, 0x0800, 0x200B, 0x2028, 0x2029, 0xD7FF, 0xE000, 0xF8FF, 0xF900, 0xFEFF,
        0xFFFD, 0xFFFE, 0xFFFF, 0x10000, 0x1F680, 0x10FFFF,
    ] {
        text.push(char::from_u32(code_point).unwrap());
    }
    let rust = serde_json::to_string(&serde_json::json!({ "text": text })).unwrap();

    assert_eq!(
        kernel::as_system_text_json(&rust),
        read_fixture("JsonEscaping.json")
    );
}
