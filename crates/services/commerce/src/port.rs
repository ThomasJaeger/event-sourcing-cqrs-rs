//! The world a workflow's reaction runs against, over the service's own adapters (ADR 0006,
//! ADR 0008). Pattern from Chapter 10.

use application::{AuthorizationMode, CommandContext};
use kernel::codec::encode_command;
use kernel::{
    Aggregate, BoxError, Command, CommandKey, DelayQueue, EventCodec, EventStore, ScheduledCommand,
    StreamId, Timestamp, whole_stream,
};
use process_manager::{
    Cause, History, IdempotencyKey, PortError, Process, ProcessManager, RepositoryError, Sent,
    SystemActor, Timeout, WorkflowPort,
};
use uuid::Uuid;

use crate::adapters::Adapters;
use crate::catalog::CommerceCommand;
use crate::dispatch::{Commerce, DispatchError};
use crate::order_lock::OrderLock;
use crate::read_models::ReadModels;

/// One reaction's port: bound to the message it answers, the process manager it acts as, and
/// the order lock it runs under, if any.
pub(crate) struct ServicePort<'c, A: Adapters> {
    commerce: &'c Commerce<A>,
    cause: &'c Cause,
    actor: SystemActor,
    /// A command the reaction sends for this order runs inside the lock the reaction holds,
    /// where C# reenters it.
    held: Option<OrderLock>,
}

impl<'c, A: Adapters> ServicePort<'c, A> {
    pub(crate) fn new(
        commerce: &'c Commerce<A>,
        cause: &'c Cause,
        actor: SystemActor,
        held: Option<OrderLock>,
    ) -> Self {
        Self {
            commerce,
            cause,
            actor,
            held,
        }
    }

    /// The context a sent command runs under, as C#'s `CausedCommandBus` builds it: the trace
    /// and the tenant of the message, the process manager as a system actor, and the step's key.
    fn caused_context(&self, key: &IdempotencyKey) -> Result<CommandContext, PortError> {
        Ok(CommandContext {
            command_id: self.cause.event_id,
            correlation_id: self.cause.correlation_id,
            actor_id: self.actor.id,
            source: self.actor.service_name.to_owned(),
            tenant: self.cause.tenant,
            authorization: AuthorizationMode::SystemActor,
            key: Some(CommandKey::new(key.as_str()).map_err(failed)?),
        })
    }
}

fn failed(error: impl Into<BoxError>) -> PortError {
    PortError::Failed(error.into())
}

/// How the repository's failures read to a reaction: a conflict is the workflow's to judge, a
/// stream it cannot replay is corrupt, and anything else is the machinery failing.
fn from_repository(error: RepositoryError) -> PortError {
    match error {
        RepositoryError::Concurrency {
            stream,
            expected_version,
        } => PortError::Conflict {
            stream,
            expected_version,
        },
        RepositoryError::Undecodable {
            stream,
            version,
            source,
        } => PortError::Corrupt {
            stream,
            version,
            source: Box::new(source),
        },
        RepositoryError::Corrupt {
            stream,
            version,
            source,
        } => PortError::Corrupt {
            stream,
            version,
            source: Box::new(source),
        },
        other => failed(other),
    }
}

impl<A: Adapters> WorkflowPort for ServicePort<'_, A> {
    async fn history<B: Aggregate>(&mut self, id: Uuid) -> Result<History<B>, PortError> {
        let stream = StreamId::new(B::STREAM_PREFIX, self.cause.tenant, id);
        let recorded = self
            .commerce
            .adapters()
            .store()
            .read_stream(&stream, 0)
            .await
            .and_then(|events| whole_stream(&stream, events))
            .map_err(failed)?;
        let mut events = Vec::with_capacity(recorded.len());
        for stored in recorded {
            let event = B::Event::decode(&stored.event_type, stored.event_version, &stored.payload)
                .map_err(|source| PortError::Corrupt {
                    stream: stream.clone(),
                    version: stored.stream_version,
                    source: Box::new(source),
                })?;
            events.push(event);
        }
        Ok(History::replay(&stream, events)?)
    }

    async fn load<P: ProcessManager>(&mut self, id: Uuid) -> Result<Process<P>, PortError> {
        self.commerce
            .processes()
            .load::<P>(self.cause.tenant, id)
            .await
            .map_err(from_repository)
    }

    async fn save<P: ProcessManager>(&mut self, process: &mut Process<P>) -> Result<(), PortError> {
        self.commerce
            .processes()
            .save(process, self.cause)
            .await
            .map_err(from_repository)
    }

    async fn look_up(&mut self, table: &'static str, key: &str) -> Result<Option<Uuid>, PortError> {
        let read_models = self.commerce.adapters().read_models();
        let tenant = self.cause.tenant;
        match table {
            order_fulfillment::SKU_TO_INVENTORY_ID => read_models.inventory_for(tenant, key).await,
            returns::ORDER_ID_TO_PAYMENT_ID => {
                let order_id = Uuid::parse_str(key).map_err(failed)?;
                read_models.payment_for(tenant, order_id).await
            }
            _ => Err(format!("the commerce service keeps no lookup table named '{table}'").into()),
        }
        .map_err(PortError::Failed)
    }

    /// Routes the command through the catalog, the one door every command enters by, so a
    /// workflow's send meets the same rules and the same lock as the API's.
    async fn send<B: Aggregate>(
        &mut self,
        command: B::Command,
        key: &IdempotencyKey,
    ) -> Result<Sent, PortError> {
        let stored = command.encode().map_err(failed)?;
        let routed =
            CommerceCommand::decode(command.command_type(), stored.as_str()).map_err(failed)?;
        let context = self.caused_context(key)?;
        match self
            .commerce
            .dispatch_within(routed, &context, self.held)
            .await
        {
            Ok(_) => Ok(Sent::Accepted),
            Err(DispatchError::Rejected { message, .. }) => Ok(Sent::Rejected { message }),
            Err(DispatchError::Concurrency {
                stream,
                expected_version,
            }) => Err(PortError::Conflict {
                stream,
                expected_version,
            }),
            // C# lets a missing aggregate, a key bound elsewhere and a send the System role may
            // not make escape as faults, so the delivery is retried rather than the step recorded
            // as failed.
            Err(
                error @ (DispatchError::NotFound { .. }
                | DispatchError::IdempotencyConflict { .. }
                | DispatchError::Unauthorized { .. }
                | DispatchError::InvalidKey(_)
                | DispatchError::Failed(_)),
            ) => Err(failed(error)),
        }
    }

    async fn schedule<T: Timeout>(
        &mut self,
        scheduled_by: &StreamId,
        step: &'static str,
        timeout: &T,
        fire_at: Timestamp,
    ) -> Result<(), PortError> {
        let key = IdempotencyKey::for_step(scheduled_by, step).map_err(failed)?;
        let command = ScheduledCommand {
            fire_at,
            command_type: T::COMMAND_TYPE.to_owned(),
            payload: encode_command(T::COMMAND_TYPE, timeout).map_err(failed)?,
            correlation_id: self.cause.correlation_id,
            causation_id: self.cause.event_id,
            actor_id: self.actor.id,
            service_name: self.actor.service_name.to_owned(),
            idempotency_key: CommandKey::new(key.as_str()).map_err(failed)?,
            scheduled_by: scheduled_by.clone(),
            step: step.to_owned(),
            tenant: self.cause.tenant,
        };
        self.commerce
            .adapters()
            .delays()
            .schedule(&command)
            .await
            .map_err(failed)
    }

    async fn cancel(
        &mut self,
        scheduled_by: &StreamId,
        step: &'static str,
        reason: &str,
    ) -> Result<(), PortError> {
        self.commerce
            .adapters()
            .delays()
            .cancel(scheduled_by, step, reason)
            .await
            .map(|_| ())
            .map_err(failed)
    }

    fn new_id(&mut self) -> Uuid {
        Uuid::new_v4()
    }
}
