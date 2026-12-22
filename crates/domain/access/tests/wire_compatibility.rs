//! The Rust codec reads every Access event the C# implementation writes and writes the same JSON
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

use access::{Role, UserRoles, UserRolesEvent};
use kernel::{Aggregate, CodecError, EventCodec, StreamId, TenantId};
use serde::Deserialize;
use serde_json::Value;
use uuid::Uuid;

const USER_ID: &str = "c5e8a2d1-7f3b-4c69-a0e4-9d2b6f81c7a3";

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

fn decode_fixture(file: &str, event_type: &str, version: u16) -> UserRolesEvent {
    UserRolesEvent::decode(event_type, version, &read_fixture(file))
        .unwrap_or_else(|error| panic!("{file}: {error:?}"))
}

fn role_of(event: &UserRolesEvent) -> Role {
    match event {
        UserRolesEvent::RoleAssigned(assigned) => assigned.role,
        UserRolesEvent::RoleRevoked(revoked) => revoked.role,
    }
}

#[test]
fn every_current_access_event_written_by_csharp_reencodes_to_the_same_json() {
    let mut covered = BTreeSet::new();
    for entry in manifest().into_iter().filter(|entry| entry.kind == "event") {
        let event_type = entry.event_type.unwrap();
        let version = entry.event_version.unwrap();
        if UserRolesEvent::current_version(&event_type) != Some(version) {
            continue;
        }
        let csharp = read_fixture(&entry.file);
        let event = decode_fixture(&entry.file, &event_type, version);
        let rust = event.encode().unwrap();

        assert_eq!(parse(&rust), parse(&csharp), "{}", entry.file);
        // A store that keeps JSON as text holds C#'s bytes exactly.
        assert_eq!(kernel::as_system_text_json(&rust), csharp, "{}", entry.file);
        // These payloads hold no decimal and no text to escape, so the same JSON is also the same
        // bytes. That pins the field order C# writes, which a store keeping JSON as text would see.
        assert_eq!(rust, csharp, "{}", entry.file);
        assert_eq!(event.event_type(), event_type, "{}", entry.file);
        covered.insert(event_type);
    }

    let listed: BTreeSet<String> = <UserRolesEvent as EventCodec>::EVENT_TYPES
        .iter()
        .map(|name| (*name).to_owned())
        .collect();
    assert_eq!(
        covered, listed,
        "every Access event needs a C# fixture at its current version"
    );
}

// The specification's messages name Admin and Support, so they pin those two numbers. Nothing
// there names Customer or System, so a swap of 0 and 3 would pass it; the fixtures catch that.
#[test]
fn each_stored_role_number_reads_as_the_role_the_model_names() {
    for (file, event_type, role) in [
        (
            "RoleAssigned.customer.v1.json",
            "RoleAssigned",
            Role::Customer,
        ),
        ("RoleRevoked.v1.json", "RoleRevoked", Role::Support),
        ("RoleAssigned.v1.json", "RoleAssigned", Role::Admin),
        ("RoleAssigned.system.v1.json", "RoleAssigned", Role::System),
    ] {
        let event = decode_fixture(file, event_type, 1);
        assert_eq!(role_of(&event), role, "{file}");
    }
}

#[test]
fn a_stored_role_that_is_not_one_of_the_four_numbers_is_malformed() {
    for role in ["4", "-1", "2.0", "\"Admin\"", "null"] {
        let payload = format!(r#"{{"user_id":"{USER_ID}","role":{role}}}"#);
        assert!(
            matches!(
                UserRolesEvent::decode("RoleAssigned", 1, &payload),
                Err(CodecError::MalformedPayload { .. })
            ),
            "role {role} was accepted"
        );
    }
}

#[test]
fn an_unknown_version_and_an_unknown_name_are_refused_by_name() {
    assert!(matches!(
        UserRolesEvent::decode("RoleAssigned", 2, "{}"),
        Err(CodecError::UnknownSchemaVersion { version: 2, .. })
    ));
    assert!(matches!(
        UserRolesEvent::decode("RolePromoted", 1, "{}"),
        Err(CodecError::UnknownEventType { .. })
    ));
}

#[test]
fn a_payload_missing_a_field_is_malformed_rather_than_defaulted() {
    let payload = format!(r#"{{"user_id":"{USER_ID}"}}"#);
    assert!(matches!(
        UserRolesEvent::decode("RoleRevoked", 1, &payload),
        Err(CodecError::MalformedPayload { .. })
    ));
}

#[test]
fn an_unknown_payload_field_is_ignored() {
    let payload = format!(r#"{{"user_id":"{USER_ID}","role":1,"granted_by":"bootstrap"}}"#);
    let event = UserRolesEvent::decode("RoleAssigned", 1, &payload).unwrap();
    assert_eq!(role_of(&event), Role::Support);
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
fn the_user_roles_stream_id_matches_the_one_csharp_builds() {
    assert_stream_ids_match_csharp::<UserRoles>();
}
