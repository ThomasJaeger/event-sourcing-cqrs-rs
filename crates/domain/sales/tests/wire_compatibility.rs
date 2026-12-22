//! The Rust codec reads every Order event the C# implementation writes and writes the same JSON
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

use kernel::{Aggregate, CodecError, EventCodec, StreamId, TenantId, Timestamp};
use sales::{Order, OrderDrafted, OrderEvent};
use serde::Deserialize;
use serde_json::Value;
use shared_kernel::MAXIMUM_AMOUNT;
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

// serde_json::Value holds numbers as f64, which cannot tell 12.5 from 12.50. The amount text is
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

fn decode_fixture(file: &str, event_type: &str, version: u16) -> OrderEvent {
    OrderEvent::decode(event_type, version, &read_fixture(file))
        .unwrap_or_else(|error| panic!("{file}: {error:?}"))
}

#[test]
fn every_current_order_event_written_by_csharp_reencodes_to_the_same_json() {
    let mut covered = BTreeSet::new();
    for entry in manifest().into_iter().filter(|entry| entry.kind == "event") {
        let event_type = entry.event_type.unwrap();
        let version = entry.event_version.unwrap();
        if OrderEvent::current_version(&event_type) != Some(version) {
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

    let listed: BTreeSet<String> = <OrderEvent as EventCodec>::EVENT_TYPES
        .iter()
        .map(|name| (*name).to_owned())
        .collect();
    assert_eq!(
        covered, listed,
        "every Order event needs a C# fixture at its current version"
    );
}

#[test]
fn a_version_1_draft_stored_with_a_null_channel_reads_as_the_unknown_channel() {
    let OrderEvent::OrderDrafted(drafted) =
        decode_fixture("OrderDrafted.v1.json", "OrderDrafted", 1)
    else {
        panic!("not a draft");
    };
    assert_eq!(drafted.channel, OrderDrafted::UNKNOWN_CHANNEL);
    assert_eq!(
        drafted.drafted_utc,
        Timestamp::parse("2026-03-14T09:26:53.5897932Z").unwrap()
    );
}

#[test]
fn a_version_1_draft_without_a_channel_key_reads_as_the_unknown_channel() {
    let payload = r#"{"order_id":"6f2b1c1e-4b8a-4d6e-9a51-0c3f7d2e8a10","customer_id":"a1d4f7c2-93e5-4b0a-8c7d-2e6f1b9a3c55","drafted_utc":"2026-03-14T09:26:53Z"}"#;
    let Ok(OrderEvent::OrderDrafted(drafted)) = OrderEvent::decode("OrderDrafted", 1, payload)
    else {
        panic!("not a draft");
    };
    assert_eq!(drafted.channel, OrderDrafted::UNKNOWN_CHANNEL);
}

#[test]
fn a_version_1_draft_that_carries_a_channel_keeps_it() {
    let payload = r#"{"order_id":"6f2b1c1e-4b8a-4d6e-9a51-0c3f7d2e8a10","customer_id":"a1d4f7c2-93e5-4b0a-8c7d-2e6f1b9a3c55","drafted_utc":"2026-03-14T09:26:53Z","channel":"Migration"}"#;
    let Ok(OrderEvent::OrderDrafted(drafted)) = OrderEvent::decode("OrderDrafted", 1, payload)
    else {
        panic!("not a draft");
    };
    assert_eq!(drafted.channel, "Migration");
}

#[test]
fn the_largest_contract_amount_survives_the_round_trip_digit_for_digit() {
    let OrderEvent::OrderPlaced(placed) =
        decode_fixture("OrderPlaced.max-amount.v1.json", "OrderPlaced", 1)
    else {
        panic!("not a placement");
    };
    assert_eq!(placed.total.amount(), MAXIMUM_AMOUNT);
    let rust = OrderEvent::OrderPlaced(placed).encode().unwrap();
    assert_eq!(amount_texts(&rust), ["99999999999999.9999"]);
}

#[test]
fn an_unknown_version_and_an_unknown_name_are_refused_by_name() {
    assert!(matches!(
        OrderEvent::decode("OrderDrafted", 3, "{}"),
        Err(CodecError::UnknownSchemaVersion { version: 3, .. })
    ));
    assert!(matches!(
        OrderEvent::decode("OrderTeleported", 1, "{}"),
        Err(CodecError::UnknownEventType { .. })
    ));
}

#[test]
fn a_payload_missing_a_field_is_malformed_rather_than_defaulted() {
    let payload = r#"{"order_id":"6f2b1c1e-4b8a-4d6e-9a51-0c3f7d2e8a10"}"#;
    assert!(matches!(
        OrderEvent::decode("OrderCompleted", 1, payload),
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
fn the_order_stream_id_matches_the_one_csharp_builds() {
    assert_stream_ids_match_csharp::<Order>();
}
