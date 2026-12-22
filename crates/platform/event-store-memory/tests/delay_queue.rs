#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

//! What the in-memory queue keeps beyond the ports: the record of a command it gave up on, as
//! C# keeps it in `delayed_commands_quarantine`. The contract shows only that such a command
//! never runs again.

use event_store_memory::{InMemoryDelayQueue, Quarantined};
use kernel::{
    BoxError, CommandKey, DelayQueue, DueCommand, DueCommands, RetryPolicy, RunDue,
    ScheduledCommand, StreamId, StreamPrefix, TenantId, Timestamp,
};
use uuid::Uuid;

/// Fails every run, naming which run it refused.
struct Refusing;

impl RunDue for Refusing {
    async fn run(&self, due: &DueCommand) -> Result<(), BoxError> {
        Err(format!("refused run {}", due.attempts + 1).into())
    }
}

#[tokio::test]
async fn the_tenth_failure_moves_the_command_to_quarantine_with_its_last_error() {
    let queue = InMemoryDelayQueue::new(RetryPolicy::CSHARP, || 0.5);
    let command = payment_timeout();
    queue.schedule(&command).await.unwrap();

    let mut runs = Vec::new();
    let mut now = command.fire_at;
    while let Some(held) = queue.commands().unwrap().first().cloned() {
        now = held.next_attempt_at.unwrap_or(now);
        assert_eq!(queue.run_due(now, &Refusing).await.unwrap(), 1);
        runs.push(now);
    }

    assert_eq!(
        runs.len(),
        10,
        "the queue gave up after {} runs",
        runs.len()
    );
    assert_eq!(
        queue.quarantined().unwrap(),
        [Quarantined {
            id: 1,
            command,
            attempts: 10,
            final_error: "refused run 10".to_owned(),
            quarantined_at: now,
        }]
    );
    // C#'s curve with the jitter at one half: half of 1, 2, 4 ... 256 seconds apart, the last
    // run 255.5 seconds after the first.
    assert_eq!(now, at("2026-03-14T12:04:15.5Z"));
}

fn payment_timeout() -> ScheduledCommand {
    let workflow = StreamId::new(
        StreamPrefix::process_manager("pm-order-fulfillment"),
        TenantId::DEFAULT,
        Uuid::new_v4(),
    );
    ScheduledCommand {
        fire_at: at("2026-03-14T12:00:00Z"),
        command_type: "TimeoutAwaitingPaymentForOrder".to_owned(),
        payload: format!(r#"{{"order_id":"{}"}}"#, Uuid::new_v4()),
        correlation_id: Uuid::new_v4(),
        causation_id: Uuid::new_v4(),
        actor_id: Uuid::new_v4(),
        service_name: "OrderFulfillment".to_owned(),
        idempotency_key: CommandKey::new(format!("{workflow}:awaiting-payment")).unwrap(),
        scheduled_by: workflow,
        step: "awaiting-payment".to_owned(),
        tenant: TenantId::DEFAULT,
    }
}

fn at(text: &str) -> Timestamp {
    Timestamp::parse(text).unwrap()
}
