//! Sending a command to the aggregate that decides it, with the rules above it around the decision.

use access::UserRoles;
use application::{CommandContext, CommandHandler, HandleError, Outcome};
use billing::Payment;
use fulfillment::{Inventory, Shipment};
use kernel::{BoxError, CommandKey, DomainError, InvalidCommandKey, StreamId};
use process_manager::ProcessManagerRepository;
use sales::Order;
use uuid::Uuid;

use crate::adapters::Adapters;
use crate::authorization::{self, Permission, Principal};
use crate::catalog::CommerceCommand;
use crate::order_lock::OrderLock;
use crate::rules::CommerceRules;

/// Why a command was not carried out.
#[derive(Debug, thiserror::Error)]
pub enum DispatchError {
    /// The aggregate, or a rule above it, refused the command. Nothing was appended. The code is
    /// stable; the message is the one C# answers with.
    #[error("{message}")]
    Rejected { code: &'static str, message: String },
    /// The command addresses an aggregate that was never created. C# answers it before the
    /// aggregate decides, with its `AggregateNotFoundException`, so a workflow's send fails the
    /// delivery rather than record a business refusal, and the API answers 404.
    #[error("Aggregate {aggregate_id} was not found.")]
    NotFound { aggregate_id: Uuid },
    /// Another command appended to the stream between this one's load and its append. Nothing
    /// was appended; sending it again decides again.
    #[error("Concurrency conflict on stream {stream} at expected version {expected_version}.")]
    Concurrency {
        stream: StreamId,
        expected_version: u32,
    },
    /// The key is bound to another request, or to one nothing can verify. Nothing was decided.
    #[error("{message}")]
    IdempotencyConflict { unverified: bool, message: String },
    /// The principal may not send the command: none of its roles grants the permission the
    /// command requires, or the order belongs to another customer. A missing permission is found
    /// before the key is claimed; another customer's order is found once the order is read, as C#
    /// finds it. Nothing was decided. The message is C#'s.
    #[error("{message}")]
    Unauthorized { message: String },
    /// The key a client sent breaks a key rule, such as the 200-byte limit. Found once the
    /// principal is authorized and before the key is claimed, where C#'s idempotency behavior
    /// finds it. Nothing was decided. The message is C#'s.
    #[error("{0}")]
    InvalidKey(#[source] InvalidCommandKey),
    /// The machinery failed: the store, the lock, a claim, or a stream this build cannot read.
    /// Nothing about the command is known to have failed, and a keyed retry is safe.
    #[error("the command could not be carried out")]
    Failed(#[source] BoxError),
}

/// The code every aggregate's error gives a command for an aggregate that does not exist.
const NOT_CREATED: &str = "not_created";

impl DispatchError {
    fn from_handle<E: DomainError>(error: HandleError<E>, aggregate_id: Uuid) -> Self {
        match error {
            HandleError::Rejected(rejection) if rejection.code() == NOT_CREATED => {
                Self::NotFound { aggregate_id }
            }
            HandleError::Rejected(rejection) => Self::Rejected {
                code: rejection.code(),
                message: rejection.to_string(),
            },
            HandleError::Refused(refusal) if refusal.code == authorization::FORBIDDEN => {
                Self::Unauthorized {
                    message: refusal.message.into_owned(),
                }
            }
            HandleError::Refused(refusal) => Self::Rejected {
                code: refusal.code,
                message: refusal.message.into_owned(),
            },
            HandleError::Concurrency {
                stream,
                expected_version,
            } => Self::Concurrency {
                stream,
                expected_version,
            },
            conflict @ HandleError::IdempotencyConflict { unverified } => {
                Self::IdempotencyConflict {
                    unverified,
                    message: conflict.to_string(),
                }
            }
            failure => Self::Failed(Box::new(failure)),
        }
    }
}

// C#'s AuthorizationCommandBehavior: inside the logging and before the idempotency claim.
// Answers the permission the command required, for a refusal the rules give later.
fn authorize(
    principal: &Principal,
    command: &CommerceCommand,
) -> Result<Permission, DispatchError> {
    let command_type = command.command_type();
    let permission = authorization::required_for_command(command_type).ok_or_else(|| {
        DispatchError::Failed(
            format!("the command {command_type} declares no permission to authorize it by").into(),
        )
    })?;
    if principal.holds(permission) {
        return Ok(permission);
    }
    Err(DispatchError::Unauthorized {
        message: authorization::command_refusal(command_type, permission),
    })
}

/// The commerce vertical's command side: every command routed to its aggregate, with the rules
/// C# keeps above the aggregates run where its pipeline runs them (ADR 0008).
#[derive(Debug)]
pub struct Commerce<A: Adapters> {
    adapters: A,
}

impl<A: Adapters> Commerce<A> {
    pub fn new(adapters: A) -> Self {
        Self { adapters }
    }

    pub fn adapters(&self) -> &A {
        &self.adapters
    }

    /// Carries out one command. The principal the context names is authorized first, then a
    /// keyed command is claimed, and its completion recorded last; between them a command that
    /// names an order runs under the order's lock.
    pub async fn dispatch(
        &self,
        command: CommerceCommand,
        context: &CommandContext,
    ) -> Result<Outcome, DispatchError> {
        self.dispatch_within(command, context, None).await
    }

    /// [`Commerce::dispatch`] for a request that carries its key as the client's text, as the API
    /// receives it. The principal is authorized first, then the key is held to its rules, then the
    /// command is carried out under it: C#'s order, so a principal who may not send the command is
    /// refused whatever key it sends, and a refused attempt costs no idempotency storage.
    pub async fn dispatch_keyed(
        &self,
        command: CommerceCommand,
        context: CommandContext,
        key: &str,
    ) -> Result<Outcome, DispatchError> {
        let (principal, permission) = self.authorize(&command, &context).await?;
        let key = CommandKey::new(key).map_err(DispatchError::InvalidKey)?;
        let context = CommandContext {
            key: Some(key),
            ..context
        };
        self.decide(command, &context, None, &principal, permission)
            .await
    }

    /// [`Commerce::dispatch`] for a command sent from inside an order's lock, as a workflow's
    /// reaction sends its commands. A command that names that order runs inside the lock rather
    /// than wait for it; one that names another order takes that order's lock.
    pub(crate) async fn dispatch_within(
        &self,
        command: CommerceCommand,
        context: &CommandContext,
        held: Option<OrderLock>,
    ) -> Result<Outcome, DispatchError> {
        let (principal, permission) = self.authorize(&command, context).await?;
        self.decide(command, context, held, &principal, permission)
            .await
    }

    /// The principal the context names, with the permission the command requires of it.
    async fn authorize(
        &self,
        command: &CommerceCommand,
        context: &CommandContext,
    ) -> Result<(Principal, Permission), DispatchError> {
        let principal = Principal::of(
            context.authorization,
            context.actor_id,
            self.adapters.read_models(),
        )
        .await
        .map_err(DispatchError::Failed)?;
        let permission = authorize(&principal, command)?;
        Ok((principal, permission))
    }

    /// Carries out an authorized command: its aggregate decides it, with the rules above the
    /// aggregate around the decision.
    async fn decide(
        &self,
        command: CommerceCommand,
        context: &CommandContext,
        held: Option<OrderLock>,
        principal: &Principal,
        permission: Permission,
    ) -> Result<Outcome, DispatchError> {
        let handler = self.handler();
        let rules = CommerceRules::new(self, held, principal, permission);
        let aggregate_id = command.aggregate_id();
        match command.bound_to(context) {
            CommerceCommand::Order(command) => handler
                .handle_with::<Order, _>(command, context, &rules)
                .await
                .map_err(|error| DispatchError::from_handle(error, aggregate_id)),
            CommerceCommand::Payment(command) => handler
                .handle_with::<Payment, _>(command, context, &rules)
                .await
                .map_err(|error| DispatchError::from_handle(error, aggregate_id)),
            CommerceCommand::Shipment(command) => handler
                .handle_with::<Shipment, _>(command, context, &rules)
                .await
                .map_err(|error| DispatchError::from_handle(error, aggregate_id)),
            CommerceCommand::Inventory(command) => handler
                .handle_with::<Inventory, _>(command, context, &rules)
                .await
                .map_err(|error| DispatchError::from_handle(error, aggregate_id)),
            CommerceCommand::UserRoles(command) => handler
                .handle::<UserRoles>(command, context)
                .await
                .map_err(|error| DispatchError::from_handle(error, aggregate_id)),
        }
    }

    /// A command handler over the service's own adapters.
    pub(crate) fn handler(&self) -> CommandHandler<&A::Store, &A::Clock, &A::Keys> {
        CommandHandler::new(
            self.adapters.store(),
            self.adapters.clock(),
            self.adapters.keys(),
        )
    }

    /// The workflows' streams, over the service's own adapters.
    pub(crate) fn processes(&self) -> ProcessManagerRepository<&A::Store, &A::Clock> {
        ProcessManagerRepository::new(self.adapters.store(), self.adapters.clock())
    }
}
