//! The lanes a worker runs: the outbox and the delay queue it drains, each C#'s
//! `PostgresNotificationListener.PollAsync`, and the subscription it follows where the event store
//! pushes its events, C#'s `KurrentSubscriptionService`.

use std::convert::Infallible;
use std::future::Future;
use std::time::Duration;

/// How long a lane waits after a failed batch before it tries again, as C# waits.
pub(crate) const BATCH_BACKOFF: Duration = Duration::from_secs(5);

/// How long the worker waits before it subscribes again, as C# waits.
pub(crate) const SUBSCRIPTION_BACKOFF: Duration = Duration::from_secs(2);

/// Runs batches until one takes nothing, then waits for `idle` to complete, and never returns.
///
/// A batch that took work is followed at once by another, so a backlog drains without waiting.
/// A failed batch rolled back and lost nothing; it is logged and tried again after `backoff`, so
/// a database that went away is not hammered while it returns.
pub(crate) async fn drain<B, BatchFut, E, I, IdleFut>(
    lane: &'static str,
    mut batch: B,
    mut idle: I,
    backoff: Duration,
) -> Infallible
where
    B: FnMut() -> BatchFut,
    BatchFut: Future<Output = Result<usize, E>>,
    E: std::error::Error + 'static,
    I: FnMut() -> IdleFut,
    IdleFut: Future<Output = ()>,
{
    loop {
        match batch().await {
            Ok(0) => idle().await,
            Ok(taken) => tracing::debug!(lane, taken, "a batch took work; the lane drains on"),
            Err(error) => {
                tracing::error!(
                    lane,
                    error = %kernel::error_chain(&error),
                    retry_in = ?backoff,
                    "a batch failed and rolled back",
                );
                tokio::time::sleep(backoff).await;
            }
        }
    }
}

/// Follows a subscription, which ends only by failing, and starts it again after `backoff`, and
/// never returns.
///
/// A subscription goes on from its checkpoint, so one that ends loses nothing: an event it offered
/// and did not record is offered again.
pub(crate) async fn follow<S, SubscriptionFut, E>(
    lane: &'static str,
    mut subscription: S,
    backoff: Duration,
) -> Infallible
where
    S: FnMut() -> SubscriptionFut,
    SubscriptionFut: Future<Output = Result<Infallible, E>>,
    E: std::error::Error + 'static,
{
    loop {
        let Err(error) = subscription().await;
        tracing::error!(
            lane,
            error = %kernel::error_chain(&error),
            retry_in = ?backoff,
            "the subscription ended; it goes on from its checkpoint",
        );
        tokio::time::sleep(backoff).await;
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]
mod tests {
    use std::convert::Infallible;
    use std::sync::Mutex;
    use std::time::Duration;

    use tokio::time::Instant;

    use super::{drain, follow};

    #[derive(Debug, thiserror::Error)]
    #[error("the batch failed")]
    struct Failed;

    /// The most steps a test lane may take. The fake batch below is ready at once, so a lane
    /// that stops waiting never yields, and the timeout in `run_lane` can never fire. Without
    /// this limit such a lane spins forever and the trace grows until the machine runs out of
    /// memory. A correct lane takes fewer than twenty steps in any of these tests.
    const STEP_LIMIT: usize = 1_000;

    /// What a lane did, in order, and when.
    #[derive(Default)]
    struct Trace(Mutex<Vec<(&'static str, Instant)>>);

    impl Trace {
        fn record(&self, step: &'static str) {
            let mut steps = self.0.lock().unwrap();
            assert!(
                steps.len() < STEP_LIMIT,
                "the lane took {STEP_LIMIT} steps without stopping, so it spins",
            );
            steps.push((step, Instant::now()));
        }

        fn steps(&self) -> Vec<&'static str> {
            self.0
                .lock()
                .unwrap()
                .iter()
                .map(|(step, _)| *step)
                .collect()
        }
    }

    /// Runs a lane for `span`, answering each batch with the next outcome and then with nothing.
    async fn run_lane(
        outcomes: Vec<Result<usize, Failed>>,
        backoff: Duration,
        span: Duration,
    ) -> Trace {
        let trace = Trace::default();
        let outcomes = Mutex::new(outcomes.into_iter());
        let batch = || {
            trace.record("batch");
            let outcome = outcomes.lock().unwrap().next().unwrap_or(Ok(0));
            async move { outcome }
        };
        let idle = || {
            trace.record("idle");
            tokio::time::sleep(Duration::from_millis(40))
        };
        let ran = tokio::time::timeout(span, drain("test", batch, idle, backoff)).await;
        assert!(ran.is_err(), "a lane returned");
        trace
    }

    #[tokio::test]
    async fn a_lane_drains_its_backlog_before_it_waits() {
        let trace = run_lane(
            vec![Ok(3), Ok(2), Ok(1)],
            Duration::from_secs(5),
            Duration::from_millis(100),
        )
        .await;

        let steps = trace.steps();
        assert_eq!(steps[..5], ["batch", "batch", "batch", "batch", "idle"]);
    }

    #[tokio::test]
    async fn a_lane_with_nothing_to_do_waits_between_batches() {
        let trace = run_lane(
            Vec::new(),
            Duration::from_secs(5),
            Duration::from_millis(150),
        )
        .await;

        let steps = trace.steps();
        assert!(steps.len() <= 10, "the lane spun: {steps:?}");
        assert!(
            steps.windows(2).all(|pair| pair[0] != pair[1]),
            "a batch or a wait ran twice in a row: {steps:?}"
        );
    }

    #[tokio::test]
    async fn a_failed_batch_backs_off_before_the_next() {
        let backoff = Duration::from_millis(60);
        let trace = run_lane(vec![Err(Failed)], backoff, Duration::from_millis(100)).await;

        let recorded = trace.0.lock().unwrap().clone();
        let (first, failed_at) = recorded[0];
        let (second, retried_at) = recorded[1];
        assert_eq!((first, second), ("batch", "batch"), "{recorded:?}");
        assert!(retried_at - failed_at >= backoff, "{recorded:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_subscription_that_ends_starts_again_after_the_backoff() {
        let trace = Trace::default();
        let subscription = || {
            trace.record("subscribe");
            async {
                tokio::time::sleep(Duration::from_millis(500)).await;
                Err::<Infallible, _>(Failed)
            }
        };

        let ran = tokio::time::timeout(
            Duration::from_secs(6),
            follow("test", subscription, Duration::from_secs(2)),
        )
        .await;

        assert!(ran.is_err(), "the lane returned");
        let recorded = trace.0.lock().unwrap().clone();
        let started = recorded[0].1;
        let at: Vec<_> = recorded.iter().map(|(_, at)| *at - started).collect();
        assert_eq!(at, [0, 2_500, 5_000].map(Duration::from_millis));
    }
}
