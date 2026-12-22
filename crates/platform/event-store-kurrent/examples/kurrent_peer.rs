//! The Rust side of `tools/csharp-kurrent-cross-check`: one adapter call per run, on the node
//! `EVENT_STORE_CONNECTION_STRING` names, in the form C#'s client takes. `csharp-peer` says how
//! the C# program drives it.

use std::process::ExitCode;

use csharp_peer::{event_call, follow, read, written};
use event_store_kurrent::{
    KurrentConnection, KurrentEventStore, KurrentSettings, KurrentSubscription, dispatch_health,
};
use kernel::BoxError;

#[tokio::main]
async fn main() -> ExitCode {
    csharp_peer::run(answer).await
}

async fn answer(call: &str) -> Result<String, BoxError> {
    if call == "settings" {
        return written(&refusals(read()?));
    }
    let settings = KurrentSettings::parse(&std::env::var("EVENT_STORE_CONNECTION_STRING")?)?;
    let connection = KurrentConnection::new(settings)?;
    match call {
        "follow" => {
            follow(async |checkpoint, bus| {
                KurrentSubscription::new(connection, checkpoint)
                    .run(bus)
                    .await
            })
            .await
        }
        "pending" => {
            let health = dispatch_health(&connection, read()?, None).await?;
            written(&health.pending_position.as_slice())
        }
        other => event_call(other, &KurrentEventStore::new(connection)).await,
    }
}

/// Why this edition refuses each connection string, null for one it takes.
fn refusals(connection_strings: Vec<String>) -> Vec<Option<String>> {
    connection_strings
        .iter()
        .map(|text| {
            KurrentSettings::parse(text)
                .err()
                .map(|error| error.to_string())
        })
        .collect()
}
