//! A checkpoint and a bus in memory, and a dispatch run until something holds.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use event_store_dynamodb::{DynamoDbConnection, DynamoDbDispatch, DynamoDbDispatchError};
use kernel::{BoxError, DispatchCheckpoint, EventBus, RelayedEvent};

/// A checkpoint in memory, and every call made of it.
#[derive(Clone, Default)]
pub(crate) struct Checkpoint(Arc<Mutex<Kept>>);

#[derive(Default)]
struct Kept {
    position: i64,
    delivered: Vec<i64>,
    broken: bool,
}

impl Checkpoint {
    pub(crate) fn starting_at(position: i64) -> Self {
        let checkpoint = Self::default();
        checkpoint.0.lock().unwrap().position = position;
        checkpoint
    }

    pub(crate) fn broken() -> Self {
        let checkpoint = Self::default();
        checkpoint.0.lock().unwrap().broken = true;
        checkpoint
    }

    pub(crate) fn delivered_positions(&self) -> Vec<i64> {
        self.0.lock().unwrap().delivered.clone()
    }
}

impl DispatchCheckpoint for Checkpoint {
    async fn position(&self) -> Result<i64, BoxError> {
        Ok(self.0.lock().unwrap().position)
    }

    async fn delivered(&self, position: i64) -> Result<(), BoxError> {
        let mut kept = self.0.lock().unwrap();
        if kept.broken {
            return Err("the checkpoint's database went away".into());
        }
        kept.position = kept.position.max(position);
        kept.delivered.push(position);
        Ok(())
    }

    async fn passed(&self, position: i64) -> Result<(), BoxError> {
        panic!("the dispatch recorded {position} as passed, which C# never does");
    }
}

/// A bus that keeps what it is offered, and refuses the event at one position.
#[derive(Clone, Default)]
pub(crate) struct Bus {
    offered: Arc<Mutex<Vec<RelayedEvent>>>,
    refused: Option<i64>,
}

impl Bus {
    pub(crate) fn refusing(position: i64) -> Self {
        Self {
            refused: Some(position),
            ..Self::default()
        }
    }

    pub(crate) fn offered(&self) -> Vec<RelayedEvent> {
        self.offered.lock().unwrap().clone()
    }

    pub(crate) fn positions(&self) -> Vec<i64> {
        self.offered()
            .iter()
            .map(|event| event.global_position)
            .collect()
    }
}

impl EventBus for Bus {
    async fn publish(&self, event: &RelayedEvent) -> Result<(), BoxError> {
        self.offered.lock().unwrap().push(event.clone());
        if self.refused == Some(event.global_position) {
            return Err("the read model's database went away".into());
        }
        Ok(())
    }
}

/// Runs a dispatch until `settled` holds. `None` when it still ran then, and otherwise the error
/// it ended with.
pub(crate) async fn follow(
    connection: &DynamoDbConnection,
    checkpoint: &Checkpoint,
    bus: &Bus,
    settled: impl Fn() -> bool,
) -> Option<DynamoDbDispatchError> {
    let dispatch = DynamoDbDispatch::new(connection.clone(), checkpoint.clone());
    let watching = async {
        while !settled() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        // Long enough for anything wrongly delivered after the last expected event to show.
        tokio::time::sleep(Duration::from_millis(400)).await;
    };
    let outcome = tokio::time::timeout(Duration::from_secs(20), async {
        tokio::select! {
            ended = dispatch.run(bus) => ended.err(),
            () = watching => None,
        }
    });
    outcome.await.expect("the dispatch did not settle")
}
