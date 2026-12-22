//! The DynamoDB adapter against LocalStack on the version C# pins.
//!
//! A table is a whole event store, so each check makes one of its own on a shared container.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use std::future::Future;
use std::pin::Pin;

use dynamodb_testing::{CREDENTIAL, LocalStack};
use event_store_dynamodb::{DynamoDbConnection, DynamoDbEventStore, DynamoDbSettings, provision};
use uuid::Uuid;

// A test crate's root looks for its modules beside it, so the paths name the folder.
#[path = "dynamodb/dispatch.rs"]
mod dispatch;
#[path = "dynamodb/feed.rs"]
mod feed;
#[path = "dynamodb/given.rs"]
mod given;
#[path = "dynamodb/health.rs"]
mod health;
#[path = "dynamodb/log.rs"]
mod log;
#[path = "dynamodb/table.rs"]
mod table;

/// A table of its own on the shared LocalStack, provisioned.
async fn fresh(service_url: &str) -> DynamoDbConnection {
    let connection = unprovisioned(service_url).await;
    provision(&connection).await.unwrap();
    connection
}

async fn unprovisioned(service_url: &str) -> DynamoDbConnection {
    let table = format!("events-{}", Uuid::new_v4());
    let settings = DynamoDbSettings::new(service_url, Some(&table)).unwrap();
    DynamoDbConnection::with_key(settings, CREDENTIAL, CREDENTIAL).await
}

#[tokio::test(flavor = "multi_thread")]
async fn the_dynamodb_adapter_keeps_the_event_store_contract() {
    let localstack = LocalStack::start().await.unwrap();
    let store = || async { DynamoDbEventStore::new(fresh(localstack.service_url()).await) };
    let kept = event_store_contract::verify(store).await;
    let unique = event_store_contract::verify_unique_event_ids(store).await;
    localstack.stop().await.unwrap();
    for ran in [kept, unique] {
        match ran {
            Ok(ran) => assert!(ran > 0),
            Err(failures) => panic!("{failures}"),
        }
    }
}

type Check = fn(String) -> Pin<Box<dyn Future<Output = ()> + Send>>;

macro_rules! checks {
    ($($name:path),+ $(,)?) => {
        [$((stringify!($name), |url| Box::pin($name(url)))),+]
    };
}

/// Runs the checks side by side, each on a table of its own.
async fn all_hold<const N: usize>(checks: [(&'static str, Check); N]) {
    let localstack = LocalStack::start().await.unwrap();
    let running = checks.map(|(name, check)| {
        let url = localstack.service_url().to_owned();
        (name, tokio::spawn(check(url)))
    });
    let mut failures = Vec::new();
    for (name, check) in running {
        if let Err(failure) = check.await {
            failures.push(format!("{name}: {failure}"));
        }
    }
    localstack.stop().await.unwrap();
    assert!(
        failures.is_empty(),
        "{} check(s) failed:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_dynamodb_adapter_keeps_the_table_as_csharp_does() {
    all_hold(checks!(
        table::an_append_writes_the_rows_csharp_writes,
        table::a_workflows_append_moves_the_counter_and_not_the_last_aggregate,
        table::a_table_is_made_once_however_many_hosts_make_it,
        table::a_table_that_was_never_made_is_named,
        table::a_table_without_its_counter_is_named,
        table::thirty_three_events_are_the_most_one_append_takes,
        table::an_event_too_large_for_a_row_is_refused_and_not_repeated,
        table::an_append_sent_again_is_a_conflict,
        table::a_row_that_does_not_read_is_named_by_its_position,
        table::a_window_starts_at_the_first_row_whatever_its_version,
        log::a_history_larger_than_one_answer_is_read_whole,
        log::the_log_passes_over_workflow_events_however_many,
        log::appends_side_by_side_leave_no_gap_and_no_reader_sees_one,
        log::a_position_still_settling_is_waited_for,
        log::a_position_that_never_settles_stops_the_log_before_it,
        log::a_version_still_settling_is_waited_for,
        log::a_version_that_never_settles_is_left_to_the_reader,
    ))
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_dynamodb_dispatch_delivers_the_log_as_csharp_does() {
    all_hold(checks!(
        dispatch::every_aggregate_event_is_delivered_in_order_and_recorded,
        dispatch::a_dispatch_goes_on_after_its_checkpoint,
        dispatch::a_refused_event_holds_back_every_later_one,
        dispatch::an_event_that_does_not_read_holds_back_every_later_one,
        dispatch::a_checkpoint_that_cannot_be_kept_ends_the_dispatch,
        dispatch::a_table_without_a_stream_still_delivers_with_every_run,
        health::the_first_event_past_the_checkpoint_waits_since_it_was_written,
        health::workflow_events_alone_leave_nothing_to_deliver,
        health::a_long_stretch_of_workflow_events_is_reported_as_incomplete,
        health::an_event_without_its_time_is_reported_as_incomplete,
        health::a_table_without_its_counter_has_no_report,
    ))
    .await;
}
