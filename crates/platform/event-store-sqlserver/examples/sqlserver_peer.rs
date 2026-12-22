//! The Rust side of `tools/csharp-sqlserver-cross-check`: one adapter call per run, on the
//! database `EVENT_STORE_CONNECTION_STRING` names, in the ADO.NET form C# takes.
//!
//! The argument names the call. Its input is JSON on standard input and its answer JSON on
//! standard output, one line, so the C# program can drive the adapter as another process would.

use std::process::ExitCode;

use csharp_peer::{Heard, Relayed, event_call, now, read, written};
use event_store_sqlserver::{
    SqlServerDelayQueue, SqlServerEventStore, SqlServerIdempotencyStore, SqlServerOutboxRelay,
    SqlServerPool, SqlServerSettings, migrate,
};
use kernel::{
    BoxError, CommandKey, DelayQueue, DueCommand, DueCommands, IdempotencyStore, RunDue,
    ScheduledCommand, StreamId, TenantId, Timestamp,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[tokio::main]
async fn main() -> ExitCode {
    csharp_peer::run(answer).await
}

async fn answer(call: &str) -> Result<String, BoxError> {
    let settings = SqlServerSettings::parse(&std::env::var("EVENT_STORE_CONNECTION_STRING")?)?;
    let pool = SqlServerPool::new(settings, 4);
    let answered = match call {
        "migrate" => written(
            &migrate(&pool)
                .await?
                .iter()
                .map(|migration| migration.version)
                .collect::<Vec<_>>(),
        ),
        "relay" => relay(pool.clone()).await,
        "schedule" => schedule(&SqlServerDelayQueue::new(pool.clone()), read()?).await,
        "cancel" => cancel(&SqlServerDelayQueue::new(pool.clone()), read()?).await,
        "run-due" => run_due(&SqlServerDelayQueue::new(pool.clone())).await,
        "claim" => claim(&SqlServerIdempotencyStore::new(pool.clone()), read()?).await,
        other => event_call(other, &SqlServerEventStore::new(pool.clone())).await,
    };
    pool.close().await;
    answered
}

#[derive(Deserialize, Serialize)]
struct Command {
    fire_at: Timestamp,
    command_type: String,
    payload: String,
    correlation_id: Uuid,
    causation_id: Uuid,
    actor_id: Uuid,
    service_name: String,
    idempotency_key: String,
    scheduled_by: String,
    step: String,
    tenant: TenantId,
}

#[derive(Deserialize)]
struct Cancel {
    scheduled_by: String,
    step: String,
    reason: String,
}

#[derive(Deserialize)]
struct Claim {
    tenant: TenantId,
    idempotency_key: String,
    fingerprint: String,
    /// Records the command as done once it is claimed, under this type name.
    command_type: Option<String>,
}

#[derive(Serialize)]
struct Claimed {
    fingerprint: Option<String>,
    completed: bool,
    recorded: Option<bool>,
}

async fn relay(pool: SqlServerPool) -> Result<String, BoxError> {
    let bus = Heard::<Relayed>::default();
    SqlServerOutboxRelay::new(pool)
        .relay_pending(now(), &bus)
        .await?;
    written(&bus.taken())
}

async fn schedule(queue: &SqlServerDelayQueue, commands: Vec<Command>) -> Result<String, BoxError> {
    for command in &commands {
        queue
            .schedule(&ScheduledCommand {
                fire_at: command.fire_at,
                command_type: command.command_type.clone(),
                payload: command.payload.clone(),
                correlation_id: command.correlation_id,
                causation_id: command.causation_id,
                actor_id: command.actor_id,
                service_name: command.service_name.clone(),
                idempotency_key: CommandKey::new(command.idempotency_key.as_str())?,
                scheduled_by: StreamId::parse(&command.scheduled_by)?,
                step: command.step.clone(),
                tenant: command.tenant,
            })
            .await?;
    }
    written(&commands.len())
}

async fn cancel(queue: &SqlServerDelayQueue, request: Cancel) -> Result<String, BoxError> {
    let stream = StreamId::parse(&request.scheduled_by)?;
    written(
        &queue
            .cancel(&stream, &request.step, &request.reason)
            .await?,
    )
}

async fn run_due(queue: &SqlServerDelayQueue) -> Result<String, BoxError> {
    let runs = Ran::default();
    queue.run_due(now(), &runs).await?;
    written(&runs.0.taken())
}

async fn claim(store: &SqlServerIdempotencyStore, claims: Vec<Claim>) -> Result<String, BoxError> {
    let mut answers = Vec::new();
    for claim in claims {
        let key = CommandKey::new(claim.idempotency_key)?;
        let held = store.claim(claim.tenant, &key, &claim.fingerprint).await?;
        let recorded = match &claim.command_type {
            Some(command_type) => Some(
                store
                    .record_completion(claim.tenant, &key, command_type)
                    .await?,
            ),
            None => None,
        };
        answers.push(Claimed {
            fingerprint: held.fingerprint,
            completed: held.completed,
            recorded,
        });
    }
    written(&answers)
}

/// Runs nothing, and keeps what it was asked to run.
#[derive(Default)]
struct Ran(Heard<Command>);

impl RunDue for Ran {
    async fn run(&self, due: &DueCommand) -> Result<(), BoxError> {
        let command = &due.command;
        self.0.keep(Command {
            fire_at: command.fire_at,
            command_type: command.command_type.clone(),
            payload: command.payload.clone(),
            correlation_id: command.correlation_id,
            causation_id: command.causation_id,
            actor_id: command.actor_id,
            service_name: command.service_name.clone(),
            idempotency_key: command.idempotency_key.as_str().to_owned(),
            scheduled_by: command.scheduled_by.to_string(),
            step: command.step.clone(),
            tenant: command.tenant,
        });
        Ok(())
    }
}
