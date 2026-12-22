//! Every command the commerce vertical accepts, and the aggregate that decides each.

use access::UserRolesCommand;
use application::{AuthorizationMode, CommandContext};
use billing::PaymentCommand;
use fulfillment::{InventoryCommand, ShipmentCommand};
use kernel::{CodecError, Command, CommandBody};
use sales::OrderCommand;
use uuid::Uuid;

/// A command for one of the vertical's aggregates.
///
/// Every command enters by the same door, its wire name and its stored form, whether it comes
/// from the API, from the delay queue or from a workflow's reaction, so one decoder routes them
/// all.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CommerceCommand {
    Order(OrderCommand),
    Payment(PaymentCommand),
    Shipment(ShipmentCommand),
    Inventory(InventoryCommand),
    UserRoles(UserRolesCommand),
}

impl CommerceCommand {
    /// Every wire name the catalog accepts.
    pub fn command_types() -> impl Iterator<Item = &'static str> {
        [
            OrderCommand::COMMAND_TYPES,
            PaymentCommand::COMMAND_TYPES,
            ShipmentCommand::COMMAND_TYPES,
            InventoryCommand::COMMAND_TYPES,
            UserRolesCommand::COMMAND_TYPES,
        ]
        .into_iter()
        .flatten()
        .copied()
    }

    /// Reads a command by wire name, from the snake_case form C# stores it in or from a host's
    /// request form of it. A name no aggregate decides is [`CodecError::UnknownCommandType`].
    pub fn decode(command_type: &str, payload: impl CommandBody) -> Result<Self, CodecError> {
        if OrderCommand::COMMAND_TYPES.contains(&command_type) {
            return OrderCommand::decode(command_type, payload).map(Self::Order);
        }
        if PaymentCommand::COMMAND_TYPES.contains(&command_type) {
            return PaymentCommand::decode(command_type, payload).map(Self::Payment);
        }
        if ShipmentCommand::COMMAND_TYPES.contains(&command_type) {
            return ShipmentCommand::decode(command_type, payload).map(Self::Shipment);
        }
        if InventoryCommand::COMMAND_TYPES.contains(&command_type) {
            return InventoryCommand::decode(command_type, payload).map(Self::Inventory);
        }
        if UserRolesCommand::COMMAND_TYPES.contains(&command_type) {
            return UserRolesCommand::decode(command_type, payload).map(Self::UserRoles);
        }
        Err(CodecError::UnknownCommandType {
            command_type: command_type.to_owned(),
        })
    }

    /// The aggregate the command addresses.
    pub fn aggregate_id(&self) -> Uuid {
        match self {
            Self::Order(command) => command.aggregate_id(),
            Self::Payment(command) => command.aggregate_id(),
            Self::Shipment(command) => command.aggregate_id(),
            Self::Inventory(command) => command.aggregate_id(),
            Self::UserRoles(command) => command.aggregate_id(),
        }
    }

    pub fn command_type(&self) -> &'static str {
        match self {
            Self::Order(command) => command.command_type(),
            Self::Payment(command) => command.command_type(),
            Self::Shipment(command) => command.command_type(),
            Self::Inventory(command) => command.command_type(),
            Self::UserRoles(command) => command.command_type(),
        }
    }

    /// The stored form: what [`CommerceCommand::decode`] reads back.
    pub fn encode(&self) -> Result<String, CodecError> {
        match self {
            Self::Order(command) => command.encode(),
            Self::Payment(command) => command.encode(),
            Self::Shipment(command) => command.encode(),
            Self::Inventory(command) => command.encode(),
            Self::UserRoles(command) => command.encode(),
        }
    }

    /// The .NET type name of the C# command record, which a keyed command's fingerprint hashes.
    pub fn type_name(&self) -> String {
        let namespace = match self {
            Self::Order(_) => OrderCommand::TYPE_NAMESPACE,
            Self::Payment(_) => PaymentCommand::TYPE_NAMESPACE,
            Self::Shipment(_) => ShipmentCommand::TYPE_NAMESPACE,
            Self::Inventory(_) => InventoryCommand::TYPE_NAMESPACE,
            Self::UserRoles(_) => UserRolesCommand::TYPE_NAMESPACE,
        };
        format!("{namespace}.{}", self.command_type())
    }

    /// The command as it runs under this context. A cancellation dispatched under any
    /// authorization names the actor the dispatch established, never the one its body claims: C#
    /// records that actor on the cancellation and fingerprints the command with it.
    pub fn bound_to(self, context: &CommandContext) -> Self {
        match self {
            Self::Order(OrderCommand::CancelOrder(mut cancel))
                if context.authorization != AuthorizationMode::Unenforced =>
            {
                cancel.issued_by_user_id = context.actor_id;
                Self::Order(OrderCommand::CancelOrder(cancel))
            }
            other => other,
        }
    }
}
