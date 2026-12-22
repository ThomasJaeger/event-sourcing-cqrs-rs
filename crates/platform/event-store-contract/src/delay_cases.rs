//! The promises every delay queue keeps: a command runs once its instant arrives, once, oldest
//! first; a cancelled one never runs; a failed one runs again after C#'s backoff until the queue
//! gives up on it; and a running one is neither cancelled nor run twice.
//!
//! The factory builds each queue with C#'s retry policy and a jitter that always answers one
//! half, so a failure on a command's `n`th run waits exactly half of `2ⁿ⁻¹` seconds, capped.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use kernel::{
    BlankArgument, BoxError, CommandKey, DelayQueue, DelayQueueError, DueCommand, DueCommands,
    RunDue, ScheduledCommand, StreamId, StreamPrefix, TenantId, Timestamp,
};
use serde_json::Value;
use tokio::sync::Notify;
use uuid::Uuid;

const CONTRACT_WORKFLOW: StreamPrefix = StreamPrefix::process_manager("pm-contract");

const A_DAY: Duration = Duration::from_secs(86_400);

fn at(text: &str) -> Timestamp {
    Timestamp::parse(text).unwrap()
}

fn noon() -> Timestamp {
    at("2026-03-14T12:00:00Z")
}

fn a_day_after(instant: Timestamp) -> Timestamp {
    instant.plus(A_DAY).unwrap()
}

fn workflow() -> StreamId {
    StreamId::new(CONTRACT_WORKFLOW, TenantId::DEFAULT, Uuid::new_v4())
}

/// A command the workflow stream schedules at one step.
fn command(stream: &StreamId, step: &str, fire_at: Timestamp) -> ScheduledCommand {
    ScheduledCommand {
        fire_at,
        command_type: "TimeoutAwaitingPaymentForOrder".to_owned(),
        payload: format!(r#"{{"order_id":"{}"}}"#, Uuid::new_v4()),
        correlation_id: Uuid::new_v4(),
        causation_id: Uuid::new_v4(),
        actor_id: Uuid::new_v4(),
        service_name: "OrderFulfillment".to_owned(),
        idempotency_key: CommandKey::new(format!("{stream}:{step}")).unwrap(),
        scheduled_by: stream.clone(),
        step: step.to_owned(),
        tenant: stream.tenant(),
    }
}

/// The payload is a JSON object, and a store may keep it in a normalized form, as `jsonb` does.
/// Everything else comes back exactly as it went in.
fn assert_runs_as_scheduled(ran: &ScheduledCommand, scheduled: &ScheduledCommand) {
    let as_json = |payload: &str| serde_json::from_str::<Value>(payload).unwrap();
    assert_eq!(as_json(&ran.payload), as_json(&scheduled.payload));
    let same_payload = ScheduledCommand {
        payload: scheduled.payload.clone(),
        ..ran.clone()
    };
    assert_eq!(&same_payload, scheduled);
}

/// Records every command it runs, and fails the steps it is told to.
#[derive(Default)]
struct Recorder {
    ran: Mutex<Vec<DueCommand>>,
    failing: Vec<String>,
}

impl Recorder {
    fn failing(steps: &[&str]) -> Self {
        Self {
            ran: Mutex::default(),
            failing: steps.iter().map(|&step| step.to_owned()).collect(),
        }
    }

    fn ran(&self) -> Vec<DueCommand> {
        self.ran.lock().unwrap().clone()
    }

    fn steps(&self) -> Vec<String> {
        self.ran().into_iter().map(|due| due.command.step).collect()
    }

    fn record(&self, due: &DueCommand) -> Result<(), BoxError> {
        self.ran.lock().unwrap().push(due.clone());
        if self.failing.contains(&due.command.step) {
            return Err(format!("the runner was told to fail {}", due.command.step).into());
        }
        Ok(())
    }
}

impl RunDue for Recorder {
    async fn run(&self, due: &DueCommand) -> Result<(), BoxError> {
        self.record(due)
    }
}

pub(crate) async fn a_command_runs_once_its_instant_arrives<Q: DelayQueue + DueCommands>(queue: Q) {
    let scheduled = command(&workflow(), "await-payment-timeout", noon());
    queue.schedule(&scheduled).await.unwrap();
    let runner = Recorder::default();

    let early = queue
        .run_due(at("2026-03-14T11:59:59.999999Z"), &runner)
        .await
        .unwrap();
    let due = queue.run_due(noon(), &runner).await.unwrap();

    assert_eq!((early, due), (0, 1), "the command ran before its instant");
    let ran = runner.ran();
    assert_eq!(ran.len(), 1);
    assert_runs_as_scheduled(&ran[0].command, &scheduled);
    assert_eq!(ran[0].attempts, 0);
}

pub(crate) async fn a_command_that_ran_never_runs_again<Q: DelayQueue + DueCommands>(queue: Q) {
    queue
        .schedule(&command(&workflow(), "await-payment-timeout", noon()))
        .await
        .unwrap();
    let runner = Recorder::default();

    queue.run_due(noon(), &runner).await.unwrap();
    let again = queue.run_due(a_day_after(noon()), &runner).await.unwrap();

    assert_eq!(again, 0);
    assert_eq!(runner.ran().len(), 1);
}

pub(crate) async fn due_commands_run_oldest_instant_first_then_in_the_order_scheduled<
    Q: DelayQueue + DueCommands,
>(
    queue: Q,
) {
    let stream = workflow();
    let ten = at("2026-03-14T10:00:00Z");
    let eleven = at("2026-03-14T11:00:00Z");
    for (step, fire_at) in [("c", eleven), ("a", ten), ("d", eleven), ("b", ten)] {
        queue
            .schedule(&command(&stream, step, fire_at))
            .await
            .unwrap();
    }
    let runner = Recorder::default();

    queue.run_due(noon(), &runner).await.unwrap();

    assert_eq!(runner.steps(), ["a", "b", "c", "d"]);
}

pub(crate) async fn one_call_runs_at_most_a_hundred_commands<Q: DelayQueue + DueCommands>(
    queue: Q,
) {
    let stream = workflow();
    for index in 0..101 {
        queue
            .schedule(&command(&stream, &format!("step-{index:03}"), noon()))
            .await
            .unwrap();
    }
    let runner = Recorder::default();

    let first = queue.run_due(noon(), &runner).await.unwrap();
    let second = queue.run_due(noon(), &runner).await.unwrap();

    assert_eq!((first, second), (100, 1));
    assert_eq!(runner.steps().last().map(String::as_str), Some("step-100"));
}

pub(crate) async fn a_cancelled_command_never_runs<Q: DelayQueue + DueCommands>(queue: Q) {
    let stream = workflow();
    let other_stream = workflow();
    for (scheduled_by, step) in [
        (&stream, "await-payment-timeout"),
        (&stream, "await-dispatch-timeout"),
        (&other_stream, "await-payment-timeout"),
    ] {
        queue
            .schedule(&command(scheduled_by, step, noon()))
            .await
            .unwrap();
    }
    let runner = Recorder::default();

    let cancelled = queue
        .cancel(&stream, "await-payment-timeout", "Payment authorized.")
        .await
        .unwrap();
    let again = queue
        .cancel(&stream, "await-payment-timeout", "Payment authorized.")
        .await
        .unwrap();
    queue.run_due(noon(), &runner).await.unwrap();

    assert!(cancelled);
    assert!(!again, "nothing was left to cancel");
    let ran: Vec<(StreamId, String)> = runner
        .ran()
        .into_iter()
        .map(|due| (due.command.scheduled_by, due.command.step))
        .collect();
    assert_eq!(
        ran,
        [
            (stream.clone(), "await-dispatch-timeout".to_owned()),
            (other_stream, "await-payment-timeout".to_owned()),
        ],
        "a cancellation names one stream and one step"
    );
}

pub(crate) async fn a_blank_step_or_reason_is_refused<Q: DelayQueue + DueCommands>(queue: Q) {
    let stream = workflow();
    let scheduled = command(&stream, "await-payment-timeout", noon());
    queue.schedule(&scheduled).await.unwrap();

    for blank in ["", "   ", "\t\n"] {
        let blank_step = ScheduledCommand {
            step: blank.to_owned(),
            ..scheduled.clone()
        };
        assert_refused_as_blank(queue.schedule(&blank_step).await, "step");
        assert_refused_as_blank(
            queue.cancel(&stream, blank, "Payment authorized.").await,
            "step",
        );
        assert_refused_as_blank(
            queue.cancel(&stream, "await-payment-timeout", blank).await,
            "reason",
        );
    }
    let runner = Recorder::default();
    queue.run_due(noon(), &runner).await.unwrap();

    assert_eq!(
        runner.steps(),
        ["await-payment-timeout"],
        "a refused call stored or cancelled a command"
    );
}

fn assert_refused_as_blank<T: std::fmt::Debug>(answer: Result<T, DelayQueueError>, argument: &str) {
    let error = answer.unwrap_err();
    let blank = error
        .0
        .downcast_ref::<BlankArgument>()
        .unwrap_or_else(|| panic!("{error:?} does not refuse a blank argument"));
    assert_eq!(blank.0, argument);
}

pub(crate) async fn a_step_scheduled_twice_is_held_twice_and_cancelled_together<
    Q: DelayQueue + DueCommands,
>(
    queue: Q,
) {
    let stream = workflow();
    let other = workflow();
    for scheduled_by in [&stream, &stream, &other, &other] {
        queue
            .schedule(&command(scheduled_by, "await-payment-timeout", noon()))
            .await
            .unwrap();
    }
    let runner = Recorder::default();

    let cancelled = queue
        .cancel(&stream, "await-payment-timeout", "Payment authorized.")
        .await
        .unwrap();
    let ran = queue.run_due(noon(), &runner).await.unwrap();

    assert!(cancelled);
    assert_eq!(ran, 2, "both of the other stream's copies run");
    assert!(
        runner
            .ran()
            .iter()
            .all(|due| due.command.scheduled_by == other),
        "a cancelled copy ran"
    );
}

pub(crate) async fn cancelling_what_already_ran_changes_nothing<Q: DelayQueue + DueCommands>(
    queue: Q,
) {
    let stream = workflow();
    queue
        .schedule(&command(&stream, "await-payment-timeout", noon()))
        .await
        .unwrap();
    queue.run_due(noon(), &Recorder::default()).await.unwrap();

    let cancelled = queue
        .cancel(&stream, "await-payment-timeout", "Payment authorized.")
        .await
        .unwrap();

    assert!(!cancelled);
}

pub(crate) async fn a_failed_command_runs_again_after_the_backoff<Q: DelayQueue + DueCommands>(
    queue: Q,
) {
    queue
        .schedule(&command(&workflow(), "await-payment-timeout", noon()))
        .await
        .unwrap();
    let runner = Recorder::failing(&["await-payment-timeout"]);

    // The first failure waits half of one second, the second half of two.
    let mut ran = Vec::new();
    for instant in [
        "2026-03-14T12:00:00Z",
        "2026-03-14T12:00:00.499999Z",
        "2026-03-14T12:00:00.5Z",
        "2026-03-14T12:00:01.499999Z",
        "2026-03-14T12:00:01.5Z",
    ] {
        ran.push(queue.run_due(at(instant), &runner).await.unwrap());
    }

    assert_eq!(ran, [1, 0, 1, 0, 1]);
    let attempts: Vec<u32> = runner.ran().into_iter().map(|due| due.attempts).collect();
    assert_eq!(
        attempts,
        [0, 1, 2],
        "each run carries the failures before it"
    );
}

pub(crate) async fn a_failure_holds_back_only_its_own_command<Q: DelayQueue + DueCommands>(
    queue: Q,
) {
    let stream = workflow();
    for step in ["a", "b", "c"] {
        queue
            .schedule(&command(&stream, step, noon()))
            .await
            .unwrap();
    }
    let runner = Recorder::failing(&["b"]);

    let ran = queue.run_due(noon(), &runner).await.unwrap();
    let after_the_backoff = queue.run_due(a_day_after(noon()), &runner).await.unwrap();

    assert_eq!((ran, after_the_backoff), (3, 1));
    assert_eq!(runner.steps(), ["a", "b", "c", "b"]);
}

pub(crate) async fn the_queue_gives_up_after_the_tenth_failure<Q: DelayQueue + DueCommands>(
    queue: Q,
) {
    let stream = workflow();
    queue
        .schedule(&command(&stream, "await-payment-timeout", noon()))
        .await
        .unwrap();
    let runner = Recorder::failing(&["await-payment-timeout"]);

    // A day apart, each call is past any backoff.
    let mut now = noon();
    for _ in 0..12 {
        queue.run_due(now, &runner).await.unwrap();
        now = a_day_after(now);
    }

    assert_eq!(
        runner.ran().len(),
        10,
        "the queue ran it ten times, no more"
    );
    let cancelled = queue
        .cancel(&stream, "await-payment-timeout", "too late")
        .await
        .unwrap();
    assert!(!cancelled, "a command the queue gave up on is out of it");
}

/// Cancels its own step while it runs, as a timeout's compensation would.
struct CancelsItself<Q> {
    queue: Arc<Q>,
    cancelled: Mutex<Option<bool>>,
}

impl<Q: DelayQueue> RunDue for CancelsItself<Q> {
    async fn run(&self, due: &DueCommand) -> Result<(), BoxError> {
        let cancelled = self
            .queue
            .cancel(&due.command.scheduled_by, &due.command.step, "compensated")
            .await?;
        *self.cancelled.lock().unwrap() = Some(cancelled);
        Ok(())
    }
}

pub(crate) async fn a_running_command_is_not_cancelled_from_under_itself<
    Q: DelayQueue + DueCommands + 'static,
>(
    queue: Q,
) {
    let queue = Arc::new(queue);
    queue
        .schedule(&command(&workflow(), "await-payment-timeout", noon()))
        .await
        .unwrap();
    let runner = CancelsItself {
        queue: Arc::clone(&queue),
        cancelled: Mutex::new(None),
    };

    let ran = queue.run_due(noon(), &runner).await.unwrap();
    let again = queue
        .run_due(a_day_after(noon()), &Recorder::default())
        .await
        .unwrap();

    assert_eq!(ran, 1);
    assert_eq!(*runner.cancelled.lock().unwrap(), Some(false));
    assert_eq!(again, 0, "the command ran to its end and is done");
}

/// Yields inside every run, so two workers' batches overlap.
#[derive(Default)]
struct Yielding {
    inner: Recorder,
}

impl RunDue for Yielding {
    async fn run(&self, due: &DueCommand) -> Result<(), BoxError> {
        tokio::task::yield_now().await;
        self.inner.record(due)
    }
}

pub(crate) async fn two_workers_never_run_the_same_command<
    Q: DelayQueue + DueCommands + 'static,
>(
    queue: Q,
) {
    let queue = Arc::new(queue);
    let stream = workflow();
    // More than one batch, so the second worker has something to take while the first runs.
    for index in 0..150 {
        queue
            .schedule(&command(&stream, &format!("step-{index:03}"), noon()))
            .await
            .unwrap();
    }
    let runner = Arc::new(Yielding::default());

    let workers: Vec<_> = (0..2)
        .map(|_| {
            let queue = Arc::clone(&queue);
            let runner = Arc::clone(&runner);
            tokio::spawn(async move { queue.run_due(noon(), &*runner).await.unwrap() })
        })
        .collect();
    let mut taken = 0;
    for worker in workers {
        taken += worker.await.unwrap();
    }
    taken += queue.run_due(noon(), &*runner).await.unwrap();

    let ran = runner.inner.steps();
    let mut distinct = ran.clone();
    distinct.sort();
    distinct.dedup();
    assert_eq!(taken, 150);
    assert_eq!(ran.len(), 150, "a command ran twice");
    assert_eq!(distinct.len(), 150);
}

/// Says when its run started, and ends it when told to.
#[derive(Default)]
struct Held {
    started: Notify,
    release: Notify,
}

impl RunDue for Held {
    async fn run(&self, _: &DueCommand) -> Result<(), BoxError> {
        self.started.notify_one();
        self.release.notified().await;
        Ok(())
    }
}

pub(crate) async fn a_command_that_takes_long_holds_up_no_other_worker<
    Q: DelayQueue + DueCommands + 'static,
>(
    queue: Q,
) {
    let queue = Arc::new(queue);
    let stream = workflow();
    queue
        .schedule(&command(&stream, "long", noon()))
        .await
        .unwrap();
    let held = Arc::new(Held::default());
    let busy = {
        let (queue, held) = (Arc::clone(&queue), Arc::clone(&held));
        tokio::spawn(async move { queue.run_due(noon(), &*held).await.unwrap() })
    };
    held.started.notified().await;
    queue
        .schedule(&command(&stream, "short", noon()))
        .await
        .unwrap();

    let other = Recorder::default();
    let taken = tokio::time::timeout(Duration::from_secs(10), queue.run_due(noon(), &other))
        .await
        .expect("the second worker waited for the first")
        .unwrap();

    assert_eq!(taken, 1);
    assert_eq!(other.steps(), ["short"]);
    held.release.notify_one();
    assert_eq!(busy.await.unwrap(), 1);
}

/// Never finishes the steps it is told to stall on, as a worker stopped mid-batch never does.
struct Stalls {
    inner: Recorder,
    stalling: &'static str,
}

impl RunDue for Stalls {
    async fn run(&self, due: &DueCommand) -> Result<(), BoxError> {
        if due.command.step == self.stalling {
            std::future::pending::<()>().await;
        }
        self.inner.record(due)
    }
}

pub(crate) async fn a_batch_cut_short_leaves_what_it_had_not_finished_due_again<
    Q: DelayQueue + DueCommands,
>(
    queue: Q,
) {
    let stream = workflow();
    for step in ["a", "b", "c"] {
        queue
            .schedule(&command(&stream, step, noon()))
            .await
            .unwrap();
    }
    let stalled = Stalls {
        inner: Recorder::default(),
        stalling: "b",
    };

    let cut_short =
        tokio::time::timeout(Duration::from_millis(200), queue.run_due(noon(), &stalled)).await;

    assert!(cut_short.is_err(), "the stalled batch finished");
    // A durable queue lets go of a cut-short batch when its transaction rolls back, which can
    // trail the cut by a moment, so the next worker looks again until the commands come back.
    let next_worker = Recorder::default();
    for _ in 0..100 {
        queue.run_due(noon(), &next_worker).await.unwrap();
        let steps = next_worker.steps();
        if steps.contains(&"b".to_owned()) && steps.contains(&"c".to_owned()) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!(
        "the unfinished commands never came back: {:?}",
        next_worker.steps()
    );
}
