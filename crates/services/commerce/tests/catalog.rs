//! The catalog against what C# fingerprints. Every command C# hashed in
//! `CommandFingerprints.json` reads through the catalog by its wire name, binds to its dispatch
//! the way C# binds it, and hashes to C#'s fingerprint from the form the catalog writes back, so a
//! keyed command that crosses editions is recognized as the same request (ADR 0008).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use std::collections::BTreeSet;

use application::{AuthorizationMode, CommandContext, fingerprint};
use commerce::CommerceCommand;
use kernel::{CodecError, TenantId};
use sales::OrderCommand;
use serde::Deserialize;
use uuid::Uuid;

#[derive(Debug, Deserialize)]
struct Entry {
    command_type: String,
    clr_type: String,
    actor_id: Uuid,
    authorization_mode: i32,
    stored: String,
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

/// The timeouts are workflow commands the delay queue delivers; the catalog routes aggregate
/// commands only.
const TIMEOUTS: [&str; 2] = [
    "TimeoutAwaitingPaymentForOrder",
    "TimeoutAwaitingDispatchForOrder",
];

fn mode(code: i32) -> AuthorizationMode {
    match code {
        0 => AuthorizationMode::Unenforced,
        1 => AuthorizationMode::AuthenticatedUser,
        2 => AuthorizationMode::SystemActor,
        other => panic!("C# has no authorization mode {other}"),
    }
}

fn dispatched_by(entry: &Entry) -> CommandContext {
    CommandContext {
        command_id: Uuid::new_v4(),
        correlation_id: Uuid::new_v4(),
        actor_id: entry.actor_id,
        source: "Api".to_owned(),
        tenant: TenantId::DEFAULT,
        authorization: mode(entry.authorization_mode),
        key: None,
    }
}

#[test]
fn every_command_csharp_fingerprinted_routes_and_hashes_as_csharp_hashed_it() {
    let entries = entries();
    assert!(entries.len() >= 29, "{} entries", entries.len());
    let mut routed = 0;

    for entry in entries
        .iter()
        .filter(|entry| !TIMEOUTS.contains(&entry.command_type.as_str()))
    {
        let context = dispatched_by(entry);
        let command = CommerceCommand::decode(&entry.command_type, entry.stored.as_str())
            .unwrap()
            .bound_to(&context);

        assert_eq!(command.command_type(), entry.command_type);
        assert_eq!(command.type_name(), entry.clr_type, "{entry:?}");
        let hashed = fingerprint(
            context.actor_id,
            context.authorization,
            &command.type_name(),
            &command.encode().unwrap(),
        )
        .unwrap();
        assert_eq!(hashed, entry.fingerprint, "{entry:?}");
        routed += 1;
    }

    assert!(routed >= 27, "only {routed} commands routed");
}

#[test]
fn csharp_fingerprinted_every_command_the_catalog_routes_but_the_access_commands() {
    // Access commands have no C# command records (ADR 0008); every other route is pinned above.
    let fingerprinted: BTreeSet<String> = entries()
        .into_iter()
        .map(|entry| entry.command_type)
        .collect();
    let unpinned: Vec<&str> = CommerceCommand::command_types()
        .filter(|command_type| !fingerprinted.contains(*command_type))
        .collect();

    assert_eq!(unpinned, ["AssignRole", "RevokeRole"]);
}

#[test]
fn a_cancellation_names_the_actor_its_dispatch_established() {
    let claimed = Uuid::new_v4();
    let body = format!(
        r#"{{"order_id":"{}","reason":"Changed my mind.","issued_by_user_id":"{claimed}"}}"#,
        Uuid::new_v4()
    );
    let issued_by = |authorization| {
        let context = CommandContext {
            command_id: Uuid::new_v4(),
            correlation_id: Uuid::new_v4(),
            actor_id: Uuid::from_u128(7),
            source: "Api".to_owned(),
            tenant: TenantId::DEFAULT,
            authorization,
            key: None,
        };
        match CommerceCommand::decode("CancelOrder", body.as_str())
            .unwrap()
            .bound_to(&context)
        {
            CommerceCommand::Order(OrderCommand::CancelOrder(cancel)) => cancel.issued_by_user_id,
            other => panic!("{other:?}"),
        }
    };

    assert_eq!(issued_by(AuthorizationMode::Unenforced), claimed);
    assert_eq!(
        issued_by(AuthorizationMode::AuthenticatedUser),
        Uuid::from_u128(7)
    );
    assert_eq!(
        issued_by(AuthorizationMode::SystemActor),
        Uuid::from_u128(7)
    );
}

#[test]
fn a_name_no_aggregate_decides_is_refused_by_name() {
    let error = CommerceCommand::decode("TimeoutAwaitingPaymentForOrder", "{}").unwrap_err();

    assert!(
        matches!(error, CodecError::UnknownCommandType { ref command_type } if command_type == "TimeoutAwaitingPaymentForOrder"),
        "{error:?}"
    );
}
