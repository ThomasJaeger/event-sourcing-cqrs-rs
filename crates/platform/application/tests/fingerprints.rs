//! The fingerprint against C#'s own. `CommandFingerprints.json` holds commands the C#
//! `CommandFingerprint` hashed, with the exact text it hashed. Each one canonicalizes and hashes
//! to the same text here, so a key either implementation bound is recognized by the other
//! (ADR 0008).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use application::{AuthorizationMode, canonical_input, fingerprint};
use serde::Deserialize;
use uuid::Uuid;

#[derive(Debug, Deserialize)]
struct Entry {
    command_type: String,
    clr_type: String,
    actor_id: Uuid,
    authorization_mode: i32,
    stored: String,
    canonical: String,
    fingerprint: String,
}

fn entries() -> Vec<Entry> {
    let text = std::fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../../fixtures/wire/csharp/CommandFingerprints.json"
    ))
    .unwrap();
    serde_json::from_str(&text).unwrap()
}

fn mode(code: i32) -> AuthorizationMode {
    match code {
        0 => AuthorizationMode::Unenforced,
        1 => AuthorizationMode::AuthenticatedUser,
        2 => AuthorizationMode::SystemActor,
        other => panic!("C# has no authorization mode {other}"),
    }
}

// Under enforced authorization C# binds a cancellation to the actor who sent it before the
// fingerprint is taken, whatever the command named (CancelOrderAuthorization). The commerce
// service makes that rewrite; the stored forms here are the commands as sent, so the test makes
// it too.
fn as_fingerprinted(entry: &Entry) -> String {
    if entry.command_type != "CancelOrder" || entry.authorization_mode == 0 {
        return entry.stored.clone();
    }
    let mut body: serde_json::Value = serde_json::from_str(&entry.stored).unwrap();
    body["issued_by_user_id"] = serde_json::Value::String(entry.actor_id.to_string());
    serde_json::to_string(&body).unwrap()
}

#[test]
fn every_command_csharp_fingerprinted_hashes_to_the_same_text_here() {
    let entries = entries();
    // A regenerated fixture that lost entries would weaken this test without failing it.
    assert!(entries.len() >= 29, "{} entries", entries.len());

    for entry in &entries {
        let stored = as_fingerprinted(entry);
        let mode = mode(entry.authorization_mode);

        let canonical = canonical_input(entry.actor_id, mode, &entry.clr_type, &stored).unwrap();
        let hashed = fingerprint(entry.actor_id, mode, &entry.clr_type, &stored).unwrap();

        assert_eq!(canonical, entry.canonical, "{entry:?}");
        assert_eq!(hashed, entry.fingerprint, "{entry:?}");
    }
}

#[test]
fn the_fixture_reaches_every_mode_and_the_hard_cases() {
    // The comparison above is only as strong as what the fixture holds.
    let entries = entries();
    for code in 0..=2 {
        assert!(
            entries.iter().any(|entry| entry.authorization_mode == code),
            "no entry under mode {code}"
        );
    }
    let canonical = entries
        .iter()
        .map(|entry| entry.canonical.as_str())
        .collect::<String>();
    for needle in [
        "\\u0027",
        "\\uD83D\\uDE00",
        "\\u2028",
        "99999999999999.9999",
        "\"Amount\":0,",
    ] {
        assert!(canonical.contains(needle), "no entry exercises {needle}");
    }
    assert!(
        entries
            .iter()
            .any(|entry| entry.stored.contains("37.50")
                && entry.canonical.contains("\"Amount\":37.5,")),
        "no entry drops a trailing zero"
    );
}
