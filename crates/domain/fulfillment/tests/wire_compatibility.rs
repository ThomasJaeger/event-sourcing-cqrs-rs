//! The Rust codecs read every Inventory and Shipment event the C# implementation writes and write
//! the same JSON back (ADR 0001). The fixtures under `fixtures/wire/csharp` are generated from the
//! C# event types by `tools/csharp-wire-fixtures`, so drift on either side fails here.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use std::collections::BTreeSet;
use std::path::PathBuf;

use fulfillment::{Inventory, InventoryEvent, Shipment, ShipmentEvent};
use kernel::{Aggregate, CodecError, EventCodec, StreamId, TenantId};
use serde::Deserialize;
use serde_json::Value;
use uuid::Uuid;

#[derive(Deserialize)]
struct ManifestEntry {
    file: String,
    kind: String,
    event_type: Option<String>,
    event_version: Option<u16>,
}

fn read_fixture(file: &str) -> String {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../../fixtures/wire/csharp")
        .join(file);
    std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display()))
}

fn manifest() -> Vec<ManifestEntry> {
    serde_json::from_str(&read_fixture("manifest.json")).unwrap()
}

fn parse(json: &str) -> Value {
    serde_json::from_str(json).unwrap()
}

// serde_json::Value holds numbers as f64, which cannot tell 12.5 from 12.50. No Fulfillment event
// carries an amount today; the comparison stays so the first one that does is held to the same
// decimal text as the Sales events. A Money field may itself be named "amount", so an object under
// that key is skipped and only the numbers kept.
fn amount_texts(json: &str) -> Vec<&str> {
    json.match_indices("\"amount\":")
        .map(|(at, key)| {
            let rest = &json[at + key.len()..];
            &rest[..rest.find([',', '}']).unwrap_or(rest.len())]
        })
        .filter(|text| !text.starts_with('{'))
        .collect()
}

// Decodes every fixture written at one of the codec's current versions, re-encodes it, and
// returns the storage names it covered.
fn reencode_every_current_fixture<E: EventCodec>() -> BTreeSet<String> {
    let mut covered = BTreeSet::new();
    for entry in manifest().into_iter().filter(|entry| entry.kind == "event") {
        let event_type = entry.event_type.unwrap();
        let version = entry.event_version.unwrap();
        if E::current_version(&event_type) != Some(version) {
            continue;
        }
        let csharp = read_fixture(&entry.file);
        let event = E::decode(&event_type, version, &csharp)
            .unwrap_or_else(|error| panic!("{}: {error:?}", entry.file));
        let rust = event.encode().unwrap();

        assert_eq!(parse(&rust), parse(&csharp), "{}", entry.file);
        // A store that keeps JSON as text holds C#'s bytes exactly.
        assert_eq!(kernel::as_system_text_json(&rust), csharp, "{}", entry.file);
        assert_eq!(amount_texts(&rust), amount_texts(&csharp), "{}", entry.file);
        assert_eq!(event.event_type(), event_type, "{}", entry.file);
        covered.insert(event_type);
    }
    covered
}

fn listed<E: EventCodec>() -> BTreeSet<String> {
    E::EVENT_TYPES
        .iter()
        .map(|name| (*name).to_owned())
        .collect()
}

#[test]
fn every_current_inventory_event_written_by_csharp_reencodes_to_the_same_json() {
    assert_eq!(
        reencode_every_current_fixture::<InventoryEvent>(),
        listed::<InventoryEvent>(),
        "every Inventory event needs a C# fixture at its current version"
    );
}

#[test]
fn every_current_shipment_event_written_by_csharp_reencodes_to_the_same_json() {
    assert_eq!(
        reencode_every_current_fixture::<ShipmentEvent>(),
        listed::<ShipmentEvent>(),
        "every Shipment event needs a C# fixture at its current version"
    );
}

#[test]
fn an_unknown_version_and_an_unknown_name_are_refused_by_name() {
    assert!(matches!(
        InventoryEvent::decode("InventoryReserved", 2, "{}"),
        Err(CodecError::UnknownSchemaVersion { version: 2, .. })
    ));
    assert!(matches!(
        ShipmentEvent::decode("ShipmentDispatched", 2, "{}"),
        Err(CodecError::UnknownSchemaVersion { version: 2, .. })
    ));
    // Each aggregate reads only its own events, even from the same context.
    assert!(matches!(
        InventoryEvent::decode("ShipmentScheduled", 1, "{}"),
        Err(CodecError::UnknownEventType { .. })
    ));
    assert!(matches!(
        ShipmentEvent::decode("InventoryCreated", 1, "{}"),
        Err(CodecError::UnknownEventType { .. })
    ));
}

#[test]
fn a_payload_missing_a_field_is_malformed_rather_than_defaulted() {
    let reserved_without_quantity = r#"{"inventory_id":"4e1c9b72-3a5d-4f80-9c6e-2b7d8a1f5e34","order_id":"6f2b1c1e-4b8a-4d6e-9a51-0c3f7d2e8a10","line_id":"0b7e3f9d-2c41-4a8e-b6d5-71f0a9c2e384","sku":"SKU-1001","reserved_utc":"2026-03-14T09:30:06Z"}"#;
    assert!(matches!(
        InventoryEvent::decode("InventoryReserved", 1, reserved_without_quantity),
        Err(CodecError::MalformedPayload { .. })
    ));

    let line_without_sku = r#"{"shipment_id":"8c3f5a19-7b2e-4d64-a0f1-6e9d3c2b7a58","order_id":"6f2b1c1e-4b8a-4d6e-9a51-0c3f7d2e8a10","destination":{"street":"1 Main St","city":"Smalltown","postal_code":"12345","country":"US"},"lines":[{"order_id":"6f2b1c1e-4b8a-4d6e-9a51-0c3f7d2e8a10","line_id":"0b7e3f9d-2c41-4a8e-b6d5-71f0a9c2e384","quantity":3}],"scheduled_utc":"2026-03-14T09:30:07.5Z"}"#;
    assert!(matches!(
        ShipmentEvent::decode("ShipmentScheduled", 1, line_without_sku),
        Err(CodecError::MalformedPayload { .. })
    ));
}

// The shipment line is shared with the schedule command, which refuses unknown fields. Stored
// lines must not inherit that: a field a newer writer added has to leave old history readable.
#[test]
fn a_field_this_build_does_not_know_is_ignored_at_any_depth() {
    let known = read_fixture("ShipmentScheduled.v1.json");
    let mut extended = parse(&known);
    extended["carrier_hint"] = Value::from("ground");
    extended["lines"][0]["bin_location"] = Value::from("A-12");

    let read_back = ShipmentEvent::decode("ShipmentScheduled", 1, &extended.to_string()).unwrap();
    assert_eq!(
        read_back,
        ShipmentEvent::decode("ShipmentScheduled", 1, &known).unwrap()
    );
}

#[test]
fn a_quantity_outside_the_32_bit_range_is_malformed() {
    let adjusted_past_the_range = r#"{"inventory_id":"4e1c9b72-3a5d-4f80-9c6e-2b7d8a1f5e34","sku":"SKU-1001","quantity_delta":2147483648,"reason":"Opening balance","adjusted_utc":"2026-03-10T08:05:12.3Z"}"#;
    assert!(matches!(
        InventoryEvent::decode("InventoryAdjusted", 1, adjusted_past_the_range),
        Err(CodecError::MalformedPayload { .. })
    ));
}

#[derive(Deserialize)]
struct StreamIdEntry {
    aggregate: String,
    tenant: Uuid,
    id: Uuid,
    stream_id: String,
}

// C# derives a stream's prefix from the aggregate's class name. Rust spells it by hand, so the
// prefix is checked against the ids C# builds, in the default-tenant form and the tenant form.
#[track_caller]
fn assert_stream_ids_match_csharp<A: Aggregate>() {
    let entries: Vec<StreamIdEntry> =
        serde_json::from_str(&read_fixture("StreamIds.json")).unwrap();
    let ours: Vec<&StreamIdEntry> = entries
        .iter()
        .filter(|entry| entry.aggregate == A::NAME)
        .collect();
    assert_eq!(
        ours.len(),
        2,
        "StreamIds.json lists {} {} times",
        A::NAME,
        ours.len()
    );
    for entry in ours {
        let tenant = TenantId::new(entry.tenant).unwrap();
        assert_eq!(
            StreamId::new(A::STREAM_PREFIX, tenant, entry.id).as_str(),
            entry.stream_id
        );
    }
}

#[test]
fn the_inventory_stream_id_matches_the_one_csharp_builds() {
    assert_stream_ids_match_csharp::<Inventory>();
}

#[test]
fn the_shipment_stream_id_matches_the_one_csharp_builds() {
    assert_stream_ids_match_csharp::<Shipment>();
}
