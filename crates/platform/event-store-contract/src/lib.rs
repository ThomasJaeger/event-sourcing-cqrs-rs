//! The event store contract: the one suite every adapter passes, as the C# reference's
//! `EventStore.ContractTests` is for its four engines.
//!
//! [`verify`] runs every event store case against a fresh, empty store from the adapter's
//! factory. [`verify_unique_event_ids`] runs the two that hold only where the engine keeps event
//! ids unique. [`verify_idempotency`] does the same for the adapter's idempotency store,
//! [`verify_workflow_lock`] for its workflow lock, and [`verify_delay_queue`] for its delay
//! queue. Each case runs in its own task, so a broken promise is reported by name and the
//! remaining cases still run. The adapter's test owns whatever infrastructure the factory needs
//! and tears it down after the run returns, which keeps containers from outliving the test
//! process.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "a test-support crate: failing loudly with a precise message is its whole job"
)]

mod cases;
mod delay_cases;
mod idempotency_cases;
mod lock_cases;

use std::any::Any;
use std::fmt;
use std::future::Future;
use std::pin::Pin;

use kernel::{DelayQueue, DueCommands, EventStore, IdempotencyStore, WorkflowLock};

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
        writeln!(f, "{} contract case(s) failed:", self.0.len())?;
        for failure in &self.0 {
            writeln!(f, "  - {}: {}", failure.case, failure.message)?;
        }
        Ok(())
    }
}

impl std::error::Error for Failures {}

/// A case: its name, and what it does with a fresh subject of its own.
type Case<S> = (
    &'static str,
    fn(S) -> Pin<Box<dyn Future<Output = ()> + Send>>,
);

macro_rules! cases_of {
    ($module:ident: $($case:ident),+ $(,)?) => {
        &[$((stringify!($case), |subject| Box::pin($module::$case(subject)))),+]
    };
}

/// Runs each case in its own task and returns how many ran.
///
/// The cases are boxed and run from one loop. An adapter's futures can be large, and awaiting
/// every case in one function would overflow a test thread's stack in a debug build.
async fn run_each<S, F, Fut>(cases: &[Case<S>], new_subject: F) -> Result<usize, Failures>
where
    F: Fn() -> Fut,
    Fut: Future<Output = S>,
{
    let mut failures = Vec::new();
    for (case, run) in cases {
        let subject = new_subject().await;
        if let Err(error) = tokio::spawn(run(subject)).await {
            failures.push(Failure {
                case,
                message: describe(error),
            });
        }
    }
    if failures.is_empty() {
        Ok(cases.len())
    } else {
        Err(Failures(failures))
    }
}

/// Runs every contract case against a fresh store from `new_store` and returns how many ran.
pub async fn verify<S, F, Fut>(new_store: F) -> Result<usize, Failures>
where
    S: EventStore + 'static,
    F: Fn() -> Fut,
    Fut: Future<Output = S>,
{
    run_each(
        cases_of!(cases:
        append_then_read_returns_the_same_events_in_order,
        reading_a_stream_that_does_not_exist_returns_nothing,
        reading_after_a_version_returns_only_the_tail,
        a_window_holds_the_first_events_and_says_whether_more_follow,
        a_window_on_a_stream_that_does_not_exist_is_empty,
        a_second_append_continues_from_the_head,
        a_stale_expected_version_is_a_concurrency_conflict_that_writes_nothing,
        an_expected_version_ahead_of_the_head_cannot_create_a_gap,
        a_malformed_batch_is_refused_before_any_event_is_written,
        a_batch_that_repeats_an_event_id_writes_nothing,
        an_empty_batch_is_a_no_op,
        read_all_spans_streams_in_commit_order_and_resumes_after_a_position,
        read_all_returns_at_most_the_requested_count,
        text_outside_ascii_round_trips_exactly,
        decimal_text_in_a_payload_keeps_its_digits,
        a_tenant_stream_keeps_its_tenant,
        a_process_manager_stream_appends_and_reads_back_in_order,
        process_manager_events_never_reach_read_all,
        each_append_path_refuses_the_other_kind_of_stream,
        reading_an_aggregate_stream_as_a_process_manager_is_refused,
        a_stale_expected_version_on_a_process_manager_stream_writes_nothing,
        ),
        new_store,
    )
    .await
}

/// Runs the cases for a store whose event ids are unique across the whole log against a fresh store
/// from `new_store`, and returns how many ran. A relational engine keeps that promise with a
/// constraint. KurrentDB makes none past a retried append, so its adapter pins its own answers
/// (ADR 0015).
pub async fn verify_unique_event_ids<S, F, Fut>(new_store: F) -> Result<usize, Failures>
where
    S: EventStore + 'static,
    F: Fn() -> Fut,
    Fut: Future<Output = S>,
{
    run_each(
        cases_of!(cases:
        a_reused_event_id_is_refused_and_is_not_a_concurrency_conflict,
        a_process_manager_event_cannot_reuse_an_aggregate_event_id,
        ),
        new_store,
    )
    .await
}

/// Runs every idempotency store case against a fresh store from `new_store` and returns how many
/// ran.
pub async fn verify_idempotency<S, F, Fut>(new_store: F) -> Result<usize, Failures>
where
    S: IdempotencyStore + 'static,
    F: Fn() -> Fut,
    Fut: Future<Output = S>,
{
    run_each(
        cases_of!(idempotency_cases:
        a_first_claim_binds_the_key_to_its_fingerprint,
        every_later_claim_answers_with_the_first_binding,
        a_completion_is_recorded_once,
        a_claim_after_the_completion_reports_it_with_the_binding,
        a_key_completed_before_any_claim_binds_to_no_fingerprint,
        a_completion_belongs_to_its_key,
        a_key_belongs_to_its_tenant,
        keys_match_exactly,
        concurrent_claims_agree_on_one_binding,
        concurrent_completions_record_once,
        ),
        new_store,
    )
    .await
}

/// Runs every workflow lock case against a fresh lock from `new_lock` and returns how many ran.
pub async fn verify_workflow_lock<L, F, Fut>(new_lock: F) -> Result<usize, Failures>
where
    L: WorkflowLock + 'static,
    F: Fn() -> Fut,
    Fut: Future<Output = L>,
{
    run_each(
        cases_of!(lock_cases:
        a_held_key_keeps_the_next_holder_waiting_until_it_is_released,
        different_keys_are_held_at_once,
        a_released_key_is_held_again_at_once,
        dropping_a_held_key_lets_the_next_holder_in,
        holders_of_one_key_take_turns,
        ),
        new_lock,
    )
    .await
}

/// Runs every delay queue case against a fresh, empty queue from `new_queue` and returns how
/// many ran.
///
/// The factory builds each queue with `RetryPolicy::CSHARP` and a jitter pinned at one half, so
/// the cases can name the instant a failed command is due again.
pub async fn verify_delay_queue<Q, F, Fut>(new_queue: F) -> Result<usize, Failures>
where
    Q: DelayQueue + DueCommands + 'static,
    F: Fn() -> Fut,
    Fut: Future<Output = Q>,
{
    run_each(
        cases_of!(delay_cases:
        a_command_runs_once_its_instant_arrives,
        a_command_that_ran_never_runs_again,
        due_commands_run_oldest_instant_first_then_in_the_order_scheduled,
        one_call_runs_at_most_a_hundred_commands,
        a_cancelled_command_never_runs,
        a_blank_step_or_reason_is_refused,
        a_step_scheduled_twice_is_held_twice_and_cancelled_together,
        cancelling_what_already_ran_changes_nothing,
        a_failed_command_runs_again_after_the_backoff,
        a_failure_holds_back_only_its_own_command,
        the_queue_gives_up_after_the_tenth_failure,
        a_running_command_is_not_cancelled_from_under_itself,
        two_workers_never_run_the_same_command,
        a_command_that_takes_long_holds_up_no_other_worker,
        a_batch_cut_short_leaves_what_it_had_not_finished_due_again,
        ),
        new_queue,
    )
    .await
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
