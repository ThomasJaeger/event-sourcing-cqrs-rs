//! The notification envelope against the bytes the C# publisher writes
//! (`tools/csharp-wire-fixtures`). A C# web host routes a notification by these fields, so a
//! difference here would leave its pages stale after a change this edition made.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use std::path::PathBuf;

use kernel::TenantId;
use projection::Notification;
use serde::Deserialize;
use uuid::Uuid;

fn read_fixture(file: &str) -> String {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../../fixtures/wire/csharp")
        .join(file);
    std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display()))
}

#[derive(Deserialize)]
struct ManifestEntry {
    file: String,
    kind: String,
}

#[test]
fn the_envelope_is_the_one_csharp_publishes() {
    let notification = Notification {
        resource_id: "a1d4f7c2-93e5-4b0a-8c7d-2e6f1b9a3c55".to_owned(),
        event_name: "OrderShipped",
    };
    let tenant =
        TenantId::new(Uuid::parse_str("3c9e5a71-0d2f-4b86-9e13-a7c4f2d8b650").unwrap()).unwrap();
    assert_eq!(
        notification.envelope("order-list", tenant).unwrap(),
        read_fixture("NotificationEnvelope.order-list.json")
    );
}

#[test]
fn every_notification_fixture_is_checked_here() {
    let manifest: Vec<ManifestEntry> =
        serde_json::from_str(&read_fixture("manifest.json")).unwrap();
    let notifications: Vec<String> = manifest
        .into_iter()
        .filter(|entry| entry.kind == "notification")
        .map(|entry| entry.file)
        .collect();
    assert_eq!(notifications, ["NotificationEnvelope.order-list.json"]);
}
