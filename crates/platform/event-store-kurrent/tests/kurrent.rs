//! The KurrentDB adapter against real KurrentDB nodes of the version C# pins.
//!
//! A node has one log, which half the checks read whole, so each check gets a node of its own. The
//! nodes are started ahead of the checks and removed after them, whether or not they passed.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use std::future::Future;
use std::pin::Pin;

use event_store_kurrent::{KurrentConnection, KurrentEventStore, KurrentSettings};
use kernel::{EventMetadata, NewEvent, StreamId, StreamPrefix, TenantId, Timestamp};
use uuid::Uuid;

// A test crate's root looks for its modules beside it, so the paths name the folder.
#[path = "kurrent/connection.rs"]
mod connection;
#[path = "kurrent/nodes.rs"]
mod nodes;
#[path = "kurrent/store.rs"]
mod store;
#[path = "kurrent/subscription.rs"]
mod subscription;

use nodes::Nodes;

const ORDER: StreamPrefix = StreamPrefix::aggregate("order");
const RETURN: StreamPrefix = StreamPrefix::process_manager("pm-return");

#[tokio::test(flavor = "multi_thread")]
async fn the_kurrentdb_adapter_keeps_the_event_store_contract() {
    install_ring();
    let nodes = Nodes::ahead(3);
    let kept = event_store_contract::verify(|| async {
        KurrentEventStore::new(connect(&nodes.fresh().await))
    })
    .await;
    nodes.remove().await;
    match kept {
        Ok(ran) => assert!(ran > 0),
        Err(failures) => panic!("{failures}"),
    }
}

type Check = fn(String) -> Pin<Box<dyn Future<Output = ()> + Send>>;

macro_rules! checks {
    ($($name:path),+ $(,)?) => {
        [$((stringify!($name), |node| Box::pin($name(node)))),+]
    };
}

#[tokio::test(flavor = "multi_thread")]
async fn the_kurrentdb_adapter_writes_and_follows_the_log_as_csharp_does() {
    install_ring();
    let checks: [(&str, Check); 15] = checks!(
        store::an_event_is_the_record_csharp_writes,
        store::a_record_without_a_tenant_belongs_to_the_default_one,
        store::a_record_that_does_not_read_is_named_by_its_position,
        store::an_append_sent_again_is_stored_once,
        store::an_event_id_on_two_streams_is_stored_on_both,
        store::the_log_is_read_on_from_every_event_of_one_append,
        store::appends_side_by_side_keep_one_order,
        store::a_read_cut_short_never_passes_for_a_whole_history,
        subscription::every_aggregate_event_is_delivered_in_order_and_recorded,
        subscription::a_subscription_goes_on_after_its_checkpoint,
        subscription::a_refused_event_holds_back_every_later_one,
        subscription::an_event_that_does_not_read_holds_back_every_later_one,
        subscription::a_checkpoint_that_cannot_be_kept_ends_the_subscription,
        subscription::a_long_stretch_without_aggregates_is_recorded_as_passed,
        subscription::dispatch_health_reads_the_first_event_past_the_checkpoint,
    );
    let nodes = Nodes::ahead(3);
    let mut failures = Vec::new();
    for (name, check) in checks {
        if let Err(failure) = tokio::spawn(check(nodes.fresh().await)).await {
            failures.push(format!("{name}: {failure}"));
        }
    }
    nodes.remove().await;
    assert!(
        failures.is_empty(),
        "{} check(s) failed:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

/// The TLS provider the hosts install, so the adapter is tested on the one it runs on. Every test
/// of this binary asks for it, and the first to ask installs it.
#[allow(deprecated, reason = "the hosts run on ring; ADR 0010 records why")]
fn install_ring() {
    tokio_rustls::rustls::crypto::ring::default_provider()
        .install_default()
        .unwrap_or_default();
}

fn connect(connection_string: &str) -> KurrentConnection {
    KurrentConnection::new(KurrentSettings::parse(connection_string).unwrap()).unwrap()
}

fn order() -> StreamId {
    StreamId::new(ORDER, TenantId::DEFAULT, Uuid::new_v4())
}

fn workflow() -> StreamId {
    StreamId::new(RETURN, TenantId::DEFAULT, Uuid::new_v4())
}

fn at(text: &str) -> Timestamp {
    Timestamp::parse(text).unwrap()
}

/// The event at `version` of a stream, its payload naming the version.
fn event(stream: &StreamId, version: u32) -> NewEvent {
    let event_id = Uuid::new_v4();
    let occurred_utc = at("2026-03-14T09:30:05.25Z");
    NewEvent {
        stream_id: stream.clone(),
        stream_version: version,
        event_id,
        event_type: "OrderNoted".to_owned(),
        event_version: 1,
        payload: format!(r#"{{"version":{version}}}"#),
        metadata: EventMetadata {
            event_id,
            correlation_id: Uuid::new_v4(),
            causation_id: Uuid::new_v4(),
            actor_id: Uuid::new_v4(),
            source: "Test".to_owned(),
            occurred_utc,
            tenant: stream.tenant(),
            idempotency_key: None,
            command_fingerprint: None,
        },
        occurred_utc,
    }
}

/// The first `count` events of a stream.
fn events(stream: &StreamId, count: u32) -> Vec<NewEvent> {
    (1..=count).map(|version| event(stream, version)).collect()
}
