//! The Rust codec reads every event the C# order fulfillment process manager writes and writes the
//! same JSON back (ADR 0001). The fixtures under `fixtures/wire/csharp` are generated from the C#
//! event types by `tools/csharp-wire-fixtures`, so drift on either side fails here.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use std::collections::BTreeSet;
use std::path::PathBuf;

use kernel::{CodecError, EventCodec, StreamId, TenantId};
use order_fulfillment::{OrderFulfillment, OrderFulfillmentEvent, OrderFulfillmentOutcome};
use process_manager::ProcessManager;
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

// serde_json::Value holds numbers as f64, which cannot tell 37.5 from 37.50. The amount text is
// part of the contract (C# keeps the decimal's scale), so compare it as written. A Money field may
// itself be named "amount", so an object under that key is skipped and only the numbers kept.
fn amount_texts(json: &str) -> Vec<&str> {
    json.match_indices("\"amount\":")
        .map(|(at, key)| {
            let rest = &json[at + key.len()..];
            &rest[..rest.find([',', '}']).unwrap_or(rest.len())]
        })
        .filter(|text| !text.starts_with('{'))
        .collect()
}

fn decode_fixture(file: &str, event_type: &str, version: u16) -> OrderFulfillmentEvent {
    OrderFulfillmentEvent::decode(event_type, version, &read_fixture(file))
        .unwrap_or_else(|error| panic!("{file}: {error:?}"))
}

// The manifest lists the return process manager's events under the same kind, so only the names
// this codec knows are ours.
#[test]
fn every_order_fulfillment_event_written_by_csharp_reencodes_to_the_same_json() {
    let mut covered = BTreeSet::new();
    for entry in manifest()
        .into_iter()
        .filter(|entry| entry.kind == "process_manager_event")
    {
        let event_type = entry.event_type.unwrap();
        let version = entry.event_version.unwrap();
        if OrderFulfillmentEvent::current_version(&event_type) != Some(version) {
            continue;
        }
        let csharp = read_fixture(&entry.file);
        let event = decode_fixture(&entry.file, &event_type, version);
        let rust = event.encode().unwrap();

        assert_eq!(parse(&rust), parse(&csharp), "{}", entry.file);
        // A store that keeps JSON as text holds C#'s bytes exactly.
        assert_eq!(kernel::as_system_text_json(&rust), csharp, "{}", entry.file);
        assert_eq!(amount_texts(&rust), amount_texts(&csharp), "{}", entry.file);
        assert_eq!(event.event_type(), event_type, "{}", entry.file);
        covered.insert(event_type);
    }

    let listed: BTreeSet<String> = <OrderFulfillmentEvent as EventCodec>::EVENT_TYPES
        .iter()
        .map(|name| (*name).to_owned())
        .collect();
    assert_eq!(
        covered, listed,
        "every order fulfillment event needs a C# fixture at its current version"
    );
}

#[test]
fn the_outcome_travels_as_the_number_csharp_writes() {
    let OrderFulfillmentEvent::OrderFulfillmentCompleted(completed) = decode_fixture(
        "OrderFulfillmentCompleted.v1.json",
        "OrderFulfillmentCompleted",
        1,
    ) else {
        panic!("not a completion");
    };
    assert_eq!(completed.outcome, OrderFulfillmentOutcome::Completed);

    let OrderFulfillmentEvent::OrderFulfillmentCompleted(cancelled) = decode_fixture(
        "OrderFulfillmentCompleted.cancelled.v1.json",
        "OrderFulfillmentCompleted",
        1,
    ) else {
        panic!("not a completion");
    };
    assert_eq!(cancelled.outcome, OrderFulfillmentOutcome::Cancelled);
}

#[test]
fn an_outcome_number_csharp_never_writes_is_malformed() {
    assert!(matches!(
        OrderFulfillmentEvent::decode("OrderFulfillmentCompleted", 1, r#"{"outcome":2}"#),
        Err(CodecError::MalformedPayload { .. })
    ));
    assert!(matches!(
        OrderFulfillmentEvent::decode("OrderFulfillmentCompleted", 1, r#"{"outcome":"Cancelled"}"#),
        Err(CodecError::MalformedPayload { .. })
    ));
}

#[test]
fn an_unknown_version_and_an_unknown_name_are_refused_by_name() {
    assert!(matches!(
        OrderFulfillmentEvent::decode("OrderFulfillmentStarted", 2, "{}"),
        Err(CodecError::UnknownSchemaVersion { version: 2, .. })
    ));
    assert!(matches!(
        OrderFulfillmentEvent::decode("ReturnProcessingStarted", 1, "{}"),
        Err(CodecError::UnknownEventType { .. })
    ));
}

#[test]
fn a_payload_missing_a_field_is_malformed_rather_than_defaulted() {
    let payload =
        r#"{"line_id":"5d8c2a17-6e4f-4b93-a1c0-8f2e7d6b4a39","sku":"SKU-1001","quantity":1}"#;
    assert!(matches!(
        OrderFulfillmentEvent::decode("ReservationFailed", 1, payload),
        Err(CodecError::MalformedPayload { .. })
    ));
}

#[derive(Deserialize)]
struct StreamIdEntry {
    process_manager: String,
    tenant: Uuid,
    id: Uuid,
    stream_id: String,
}

// C# derives a process manager's prefix from its class name. Rust spells it by hand, so the prefix
// is checked against the ids C# builds, in the default-tenant form and the tenant form.
#[test]
fn the_process_manager_stream_id_matches_the_one_csharp_builds() {
    let entries: Vec<StreamIdEntry> =
        serde_json::from_str(&read_fixture("ProcessManagerStreamIds.json")).unwrap();
    let ours: Vec<&StreamIdEntry> = entries
        .iter()
        .filter(|entry| entry.process_manager == OrderFulfillment::NAME)
        .collect();
    assert_eq!(
        ours.len(),
        2,
        "ProcessManagerStreamIds.json lists {} {} times",
        OrderFulfillment::NAME,
        ours.len()
    );
    for entry in ours {
        let tenant = TenantId::new(entry.tenant).unwrap();
        assert_eq!(
            StreamId::new(OrderFulfillment::STREAM_PREFIX, tenant, entry.id).as_str(),
            entry.stream_id
        );
    }
}
