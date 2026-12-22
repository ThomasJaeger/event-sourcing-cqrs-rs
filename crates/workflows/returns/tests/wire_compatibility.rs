//! The Rust codec reads every Return event the C# implementation writes and writes the same JSON
//! back (ADR 0001), and the workflow's streams carry the ids C# builds. The fixtures under
//! `fixtures/wire/csharp` are generated from the C# types by `tools/csharp-wire-fixtures`, so
//! drift on either side fails here.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use std::collections::BTreeSet;
use std::path::PathBuf;

use fulfillment::ShipmentEvent;
use kernel::{CodecError, EventCodec, StreamId, TenantId};
use process_manager::{Message, ProcessManager};
use returns::{ReturnEvent, ReturnMessage, ReturnWorkflow};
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

// The manifest lists both workflows' events under one kind. The ones this codec does not know at
// that version belong to order fulfillment, or to a schema version this build no longer writes.
#[test]
fn every_return_event_written_by_csharp_reencodes_to_the_same_json() {
    let mut covered = BTreeSet::new();
    for entry in manifest()
        .into_iter()
        .filter(|entry| entry.kind == "process_manager_event")
    {
        let event_type = entry.event_type.unwrap();
        let version = entry.event_version.unwrap();
        if ReturnEvent::current_version(&event_type) != Some(version) {
            continue;
        }
        let csharp = read_fixture(&entry.file);
        let event = ReturnEvent::decode(&event_type, version, &csharp)
            .unwrap_or_else(|error| panic!("{}: {error:?}", entry.file));
        let rust = event.encode().unwrap();

        assert_eq!(parse(&rust), parse(&csharp), "{}", entry.file);
        // A store that keeps JSON as text holds C#'s bytes exactly.
        assert_eq!(kernel::as_system_text_json(&rust), csharp, "{}", entry.file);
        assert_eq!(event.event_type(), event_type, "{}", entry.file);
        assert_eq!(event.event_version(), version, "{}", entry.file);
        covered.insert(event_type);
    }

    let listed: BTreeSet<String> = <ReturnEvent as EventCodec>::EVENT_TYPES
        .iter()
        .map(|name| (*name).to_owned())
        .collect();
    assert_eq!(
        covered, listed,
        "every Return event needs a C# fixture at its current version"
    );
}

#[test]
fn a_payload_missing_a_field_is_malformed_rather_than_defaulted() {
    assert!(matches!(
        ReturnEvent::decode("ReturnProcessingStuck", 1, "{}"),
        Err(CodecError::MalformedPayload { .. })
    ));
}

#[test]
fn an_unknown_version_and_an_unknown_name_are_refused_by_name() {
    assert!(matches!(
        ReturnEvent::decode("ReturnProcessingStarted", 2, "{}"),
        Err(CodecError::UnknownSchemaVersion { version: 2, .. })
    ));
    assert!(matches!(
        ReturnEvent::decode("ReservationReleased", 1, "{}"),
        Err(CodecError::UnknownEventType { .. })
    ));
}

// The delivered event arrives in the Shipment's stored form, so the workflow reads it through the
// Shipment codec rather than a copy of its shape.
#[test]
fn the_returned_shipment_csharp_writes_arrives_as_the_shipment_codec_reads_it() {
    let csharp = read_fixture("ShipmentReturned.v1.json");
    let ShipmentEvent::ShipmentReturned(expected) =
        ShipmentEvent::decode("ShipmentReturned", 1, &csharp).unwrap()
    else {
        panic!("not a return");
    };

    let ReturnMessage::ShipmentReturned(returned) =
        ReturnMessage::from_event("ShipmentReturned", 1, &csharp).unwrap();
    assert_eq!(returned, expected);
}

#[test]
fn another_shipment_event_is_not_a_message_the_return_reacts_to() {
    let dispatched = read_fixture("ShipmentDispatched.v1.json");
    assert!(matches!(
        ReturnMessage::from_event("ShipmentDispatched", 1, &dispatched),
        Err(CodecError::UnknownEventType { .. })
    ));
    assert_eq!(ReturnMessage::current_version("ShipmentDispatched"), None);
    assert_eq!(ReturnMessage::current_version("ShipmentReturned"), Some(1));
}

#[test]
fn the_return_schedules_no_timeouts_so_every_timeout_is_refused() {
    assert!(<ReturnMessage as Message>::TIMEOUT_TYPES.is_empty());
    assert!(matches!(
        ReturnMessage::from_timeout(
            "TimeoutAwaitingPaymentForOrder",
            r#"{"order_id":"6f2b1c1e-4b8a-4d6e-9a51-0c3f7d2e8a10"}"#
        ),
        Err(CodecError::UnknownCommandType { .. })
    ));
}

#[derive(Deserialize)]
struct ProcessManagerStreamIdEntry {
    process_manager: String,
    tenant: Uuid,
    id: Uuid,
    stream_id: String,
}

// Rust spells the prefix by hand, so it is checked against the stream ids C# builds, in the
// default-tenant form and the tenant form.
#[test]
fn the_return_stream_id_matches_the_one_csharp_builds() {
    let entries: Vec<ProcessManagerStreamIdEntry> =
        serde_json::from_str(&read_fixture("ProcessManagerStreamIds.json")).unwrap();
    let ours: Vec<&ProcessManagerStreamIdEntry> = entries
        .iter()
        .filter(|entry| entry.process_manager == ReturnWorkflow::NAME)
        .collect();
    let default_tenant = TenantId::DEFAULT.as_uuid();
    assert!(
        ours.iter().any(|entry| entry.tenant == default_tenant),
        "ProcessManagerStreamIds.json has no default-tenant Return stream"
    );
    assert!(
        ours.iter().any(|entry| entry.tenant != default_tenant),
        "ProcessManagerStreamIds.json has no Return stream for another tenant"
    );
    for entry in ours {
        let tenant = TenantId::new(entry.tenant).unwrap();
        assert_eq!(
            StreamId::new(ReturnWorkflow::STREAM_PREFIX, tenant, entry.id).as_str(),
            entry.stream_id
        );
    }
}
