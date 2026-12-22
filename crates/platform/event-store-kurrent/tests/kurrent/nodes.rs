//! KurrentDB nodes started ahead of the checks that use them.

use kurrent_testing::KurrentNode;
use tokio::sync::{Mutex, mpsc};
use tokio::task::JoinSet;

/// Hands out one fresh node after another, and removes each when the next is asked for.
pub(crate) struct Nodes {
    ready: Mutex<mpsc::Receiver<KurrentNode>>,
    used: Mutex<Option<KurrentNode>>,
    starting: JoinSet<()>,
}

impl Nodes {
    /// Keeps `ahead` nodes starting or waiting. A node takes about five seconds to elect itself.
    pub(crate) fn ahead(ahead: usize) -> Self {
        let (hand_over, ready) = mpsc::channel(1);
        let mut starting = JoinSet::new();
        for _ in 0..ahead {
            let hand_over = hand_over.clone();
            starting.spawn(async move {
                while !hand_over.is_closed() {
                    let node = KurrentNode::start().await.unwrap();
                    if let Err(unwanted) = hand_over.send(node).await {
                        unwanted.0.stop().await.unwrap();
                    }
                }
            });
        }
        Self {
            ready: Mutex::new(ready),
            used: Mutex::new(None),
            starting,
        }
    }

    /// A fresh node's connection string. It serves until the next call.
    pub(crate) async fn fresh(&self) -> String {
        let node = self.ready.lock().await.recv().await.unwrap();
        let connection_string = node.connection_string().to_owned();
        if let Some(used) = self.used.lock().await.replace(node) {
            used.stop().await.unwrap();
        }
        connection_string
    }

    /// Removes every node, those still starting included.
    pub(crate) async fn remove(self) {
        let mut ready = self.ready.into_inner();
        ready.close();
        while let Some(unwanted) = ready.recv().await {
            unwanted.stop().await.unwrap();
        }
        if let Some(used) = self.used.into_inner() {
            used.stop().await.unwrap();
        }
        let mut starting = self.starting;
        while let Some(ended) = starting.join_next().await {
            ended.unwrap();
        }
    }
}
