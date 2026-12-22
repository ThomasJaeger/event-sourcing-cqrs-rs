//! The Rust codec reads every Payment event the C# implementation writes and writes the same JSON
//! back (ADR 0001). The fixtures under `fixtures/wire/csharp` are generated from the C# event
//! types by `tools/csharp-wire-fixtures`, so drift on either side fails here.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use std::collections::BTreeSet;
use std::path::PathBuf;

use billing::{Payment, PaymentEvent};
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

// serde_json::Value holds numbers as f64, which cannot tell 37.5 from 37.50. The amount text is
// part of the contract (C# keeps the decimal's scale), so compare it as written. A payment's
// Money sits under the key "amount" as well, so the object is skipped and only the numbers kept.
fn amount_texts(json: &str) -> Vec<&str> {
    json.match_indices("\"amount\":")
        .map(|(at, key)| {
            let rest = &json[at + key.len()..];
            &rest[..rest.find([',', '}']).unwrap_or(rest.len())]
        })
        .filter(|text| !text.starts_with('{'))
        .collect()
}

fn decode_fixture(file: &str, event_type: &str, version: u16) -> PaymentEvent {
    PaymentEvent::decode(event_type, version, &read_fixture(file))
        .unwrap_or_else(|error| panic!("{file}: {error:?}"))
}

#[test]
fn every_current_payment_event_written_by_csharp_reencodes_to_the_same_json() {
    let mut covered = BTreeSet::new();
    for entry in manifest().into_iter().filter(|entry| entry.kind == "event") {
        let event_type = entry.event_type.unwrap();
        let version = entry.event_version.unwrap();
        if PaymentEvent::current_version(&event_type) != Some(version) {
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

    let listed: BTreeSet<String> = <PaymentEvent as EventCodec>::EVENT_TYPES
        .iter()
        .map(|name| (*name).to_owned())
        .collect();
    assert_eq!(
        covered, listed,
        "every Payment event needs a C# fixture at its current version"
    );
}

// Pins what the comparison above sees, so a helper that matched nothing could not pass it by
// comparing two empty lists.
#[test]
fn amounts_keep_the_scale_csharp_wrote_them_with() {
    for (file, event_type, text) in [
        ("PaymentAuthorized.v1.json", "PaymentAuthorized", "37.50"),
        ("PaymentAuthorized.jpy.v1.json", "PaymentAuthorized", "4500"),
        ("PaymentCaptured.v1.json", "PaymentCaptured", "37.50"),
        ("PaymentRefunded.v1.json", "PaymentRefunded", "37.50"),
    ] {
        let rust = decode_fixture(file, event_type, 1).encode().unwrap();
        assert_eq!(amount_texts(&rust), [text], "{file}");
    }
}

#[test]
fn an_unknown_version_and_an_unknown_name_are_refused_by_name() {
    assert!(matches!(
        PaymentEvent::decode("PaymentAuthorized", 2, "{}"),
        Err(CodecError::UnknownSchemaVersion { version: 2, .. })
    ));
    assert!(matches!(
        PaymentEvent::decode("PaymentDeclined", 1, "{}"),
        Err(CodecError::UnknownEventType { .. })
    ));
}

#[test]
fn a_payload_missing_a_field_is_malformed_rather_than_defaulted() {
    let payload = r#"{"payment_id":"5a7d2e9c-1b4f-4c83-9e60-f3a8b1c6d247","voided_utc":"2026-03-15T11:00:02.001Z"}"#;
    assert!(matches!(
        PaymentEvent::decode("PaymentVoided", 1, payload),
        Err(CodecError::MalformedPayload { .. })
    ));
}

#[test]
fn a_payload_with_a_field_this_version_does_not_know_still_reads() {
    let payload = r#"{"payment_id":"5a7d2e9c-1b4f-4c83-9e60-f3a8b1c6d247","reason":"Order cancelled","voided_utc":"2026-03-15T11:00:02.001Z","voided_by":"support"}"#;
    let Ok(PaymentEvent::PaymentVoided(voided)) = PaymentEvent::decode("PaymentVoided", 1, payload)
    else {
        panic!("not a void");
    };
    assert_eq!(voided.reason, "Order cancelled");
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
fn the_payment_stream_id_matches_the_one_csharp_builds() {
    assert_stream_ids_match_csharp::<Payment>();
}
