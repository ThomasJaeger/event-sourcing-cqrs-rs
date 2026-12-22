//! The Rust side of `tools/csharp-dynamodb-cross-check`: one adapter call per run, on the table the
//! hosts' own two keys name, signed with the credentials in the environment. `csharp-peer` says how
//! the C# program drives it.

use std::process::ExitCode;

use csharp_peer::{event_call, follow, read, written};
use event_store_dynamodb::{
    DynamoDbConnection, DynamoDbDispatch, DynamoDbEventStore, DynamoDbSettings, dispatch_health,
    provision,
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
    let service_url = std::env::var("EVENT_STORE_DYNAMODB_SERVICE_URL")?;
    let table = std::env::var("EVENT_STORE_DYNAMODB_TABLE_NAME")?;
    let settings = DynamoDbSettings::new(&service_url, Some(&table))?;
    let connection = DynamoDbConnection::new(settings).await;
    match call {
        "provision" => {
            provision(&connection).await?;
            written(&true)
        }
        "follow" => {
            follow(async |checkpoint, bus| {
                DynamoDbDispatch::new(connection, checkpoint).run(bus).await
            })
            .await
        }
        "pending" => {
            let health = dispatch_health(&connection, read()?, None).await?;
            written(&health.pending_position.as_slice())
        }
        other => event_call(other, &DynamoDbEventStore::new(connection)).await,
    }
}

/// Why this edition refuses each service URL and table name, null for a pair it takes.
fn refusals(settings: Vec<(String, Option<String>)>) -> Vec<Option<String>> {
    settings
        .iter()
        .map(|(service_url, table)| {
            DynamoDbSettings::new(service_url, table.as_deref())
                .err()
                .map(|error| error.to_string())
        })
        .collect()
}
