//! The event store contract: the one suite every adapter passes, as the C# reference's
//! `EventStore.ContractTests` is for its four engines.
//!
//! [`verify`] runs every case against a fresh, empty store from the adapter's factory. Each case
//! runs in its own task, so a broken promise is reported by name and the remaining cases still
//! run. The adapter's test owns whatever infrastructure the factory needs and tears it down after
//! `verify` returns, which keeps containers from outliving the test process.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "a test-support crate: failing loudly with a precise message is its whole job"
)]

mod cases;

use std::any::Any;
use std::fmt;
use std::future::Future;

use kernel::EventStore;

/// One case that broke its promise, with the assertion that said so.
#[derive(Debug)]
pub struct Failure {
    pub case: &'static str,
    pub message: String,
}

/// The cases a store failed. Displays as one readable test failure.
#[derive(Debug)]
pub struct Failures(pub Vec<Failure>);

impl fmt::Display for Failures {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(f, "{} event store contract case(s) failed:", self.0.len())?;
        for failure in &self.0 {
            writeln!(f, "  - {}: {}", failure.case, failure.message)?;
        }
        Ok(())
    }
}

impl std::error::Error for Failures {}

/// Runs every contract case against a fresh store from `new_store` and returns how many ran.
pub async fn verify<S, F, Fut>(new_store: F) -> Result<usize, Failures>
where
    S: EventStore + 'static,
    F: Fn() -> Fut,
    Fut: Future<Output = S>,
{
    let mut failures = Vec::new();
    let mut ran = 0;

    macro_rules! run {
        ($($case:ident),+ $(,)?) => {$(
            ran += 1;
            let store = new_store().await;
            if let Err(error) = tokio::spawn(cases::$case(store)).await {
                failures.push(Failure { case: stringify!($case), message: describe(error) });
            }
        )+};
    }

    run!(
        append_then_read_returns_the_same_events_in_order,
        reading_a_stream_that_does_not_exist_returns_nothing,
        reading_after_a_version_returns_only_the_tail,
        a_second_append_continues_from_the_head,
        a_stale_expected_version_is_a_concurrency_conflict_that_writes_nothing,
        an_expected_version_ahead_of_the_head_cannot_create_a_gap,
        a_malformed_batch_is_refused_before_any_event_is_written,
        a_reused_event_id_is_refused_and_is_not_a_concurrency_conflict,
        a_batch_that_repeats_an_event_id_writes_nothing,
        an_empty_batch_is_a_no_op,
        read_all_spans_streams_in_commit_order_and_resumes_after_a_position,
        read_all_returns_at_most_the_requested_count,
        text_outside_ascii_round_trips_exactly,
        decimal_text_in_a_payload_keeps_its_digits,
        a_tenant_stream_keeps_its_tenant,
    );

    if failures.is_empty() {
        Ok(ran)
    } else {
        Err(Failures(failures))
    }
}

fn describe(error: tokio::task::JoinError) -> String {
    if !error.is_panic() {
        return error.to_string();
    }
    let payload: Box<dyn Any + Send> = error.into_panic();
    match payload.downcast::<String>() {
        Ok(message) => *message,
        Err(payload) => match payload.downcast::<&'static str>() {
            Ok(message) => (*message).to_owned(),
            Err(_) => "the case panicked with a non-text payload".to_owned(),
        },
    }
}
