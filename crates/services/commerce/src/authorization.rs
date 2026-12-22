//! Who may send which command, and which orders a customer may touch: C#'s role-based
//! authorization (C# ADRs 0026 and 0028), checked where its pipeline and handlers check it.
//!
//! A command is authorized before its key is claimed, so a refused attempt costs no idempotency
//! storage. A signed-in user's roles come from the current-roles read model, never from the
//! caller. A workflow acts under the System role. An unenforced dispatch, an operator's tool,
//! checks nothing.
//!
//! The policy is data here and data in C#. `fixtures/wire/csharp/Authorization.json` holds C#'s,
//! and a test compares the two.

use std::collections::BTreeSet;
use std::fmt;

use access::Role;
use application::AuthorizationMode;
use kernel::BoxError;
use uuid::Uuid;

use crate::read_models::ReadModels;

/// Something a role may do. The names and their order are C#'s `Permission` enum.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Permission {
    PlaceOrder,
    DraftOrder,
    ViewOrder,
    CancelOrder,
    ManageOrderLines,
    ShipOrder,
    ViewCustomer,
    ViewInventory,
    ViewShipment,
    ProcessReturn,
    ReserveInventory,
    ReleaseInventory,
    CreateInventory,
    AdjustInventory,
    AuthorizePayment,
    CapturePayment,
    RefundPayment,
    VoidPayment,
    ScheduleShipment,
    DispatchShipment,
    DeliverShipment,
    MarkOrderCompleted,
    ViewOrderThroughput,
    AccessAdminConsole,
    RebuildProjection,
}

impl Permission {
    /// Every permission, in C#'s declaration order.
    pub const ALL: [Self; 25] = [
        Self::PlaceOrder,
        Self::DraftOrder,
        Self::ViewOrder,
        Self::CancelOrder,
        Self::ManageOrderLines,
        Self::ShipOrder,
        Self::ViewCustomer,
        Self::ViewInventory,
        Self::ViewShipment,
        Self::ProcessReturn,
        Self::ReserveInventory,
        Self::ReleaseInventory,
        Self::CreateInventory,
        Self::AdjustInventory,
        Self::AuthorizePayment,
        Self::CapturePayment,
        Self::RefundPayment,
        Self::VoidPayment,
        Self::ScheduleShipment,
        Self::DispatchShipment,
        Self::DeliverShipment,
        Self::MarkOrderCompleted,
        Self::ViewOrderThroughput,
        Self::AccessAdminConsole,
        Self::RebuildProjection,
    ];

    /// The permission's name, as C# writes it in its messages.
    pub const fn name(self) -> &'static str {
        match self {
            Self::PlaceOrder => "PlaceOrder",
            Self::DraftOrder => "DraftOrder",
            Self::ViewOrder => "ViewOrder",
            Self::CancelOrder => "CancelOrder",
            Self::ManageOrderLines => "ManageOrderLines",
            Self::ShipOrder => "ShipOrder",
            Self::ViewCustomer => "ViewCustomer",
            Self::ViewInventory => "ViewInventory",
            Self::ViewShipment => "ViewShipment",
            Self::ProcessReturn => "ProcessReturn",
            Self::ReserveInventory => "ReserveInventory",
            Self::ReleaseInventory => "ReleaseInventory",
            Self::CreateInventory => "CreateInventory",
            Self::AdjustInventory => "AdjustInventory",
            Self::AuthorizePayment => "AuthorizePayment",
            Self::CapturePayment => "CapturePayment",
            Self::RefundPayment => "RefundPayment",
            Self::VoidPayment => "VoidPayment",
            Self::ScheduleShipment => "ScheduleShipment",
            Self::DispatchShipment => "DispatchShipment",
            Self::DeliverShipment => "DeliverShipment",
            Self::MarkOrderCompleted => "MarkOrderCompleted",
            Self::ViewOrderThroughput => "ViewOrderThroughput",
            Self::AccessAdminConsole => "AccessAdminConsole",
            Self::RebuildProjection => "RebuildProjection",
        }
    }
}

impl fmt::Display for Permission {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// What a role grants: C#'s `RolePermissionPolicy.Default`, each list in declaration order.
pub fn granted_by(role: Role) -> &'static [Permission] {
    use Permission::*;
    match role {
        Role::Customer => &[
            PlaceOrder,
            DraftOrder,
            ViewOrder,
            CancelOrder,
            ManageOrderLines,
        ],
        Role::Support => &[
            ViewOrder,
            ViewCustomer,
            ViewInventory,
            ViewShipment,
            ProcessReturn,
        ],
        Role::Admin => &Permission::ALL,
        Role::System => &[
            CancelOrder,
            ReserveInventory,
            ReleaseInventory,
            AdjustInventory,
            AuthorizePayment,
            VoidPayment,
            ScheduleShipment,
            MarkOrderCompleted,
        ],
    }
}

/// Whether any of the roles grants the permission: C#'s `PermissionAuthorizer`.
pub fn is_authorized(roles: &BTreeSet<Role>, permission: Permission) -> bool {
    roles
        .iter()
        .any(|role| granted_by(*role).contains(&permission))
}

/// The permission a command requires, by the command's type name: the `RequiredPermission` each
/// C# command declares. C# changes roles outside its command pipeline, so it declares none for a
/// role change. Here a role change is a command, and only a role that may use the admin console
/// sends one.
pub fn required_for_command(command_type: &str) -> Option<Permission> {
    use Permission::*;
    Some(match command_type {
        "DraftOrder" => DraftOrder,
        "AddOrderLine" | "RemoveOrderLine" | "SetOrderShippingAddress" => ManageOrderLines,
        "PlaceOrder" => PlaceOrder,
        "CancelOrder" => CancelOrder,
        "ShipOrder" => ShipOrder,
        "MarkOrderCompleted" => MarkOrderCompleted,
        "AuthorizePayment" => AuthorizePayment,
        "CapturePayment" => CapturePayment,
        "RefundPayment" => RefundPayment,
        "VoidPayment" => VoidPayment,
        "CreateInventory" => CreateInventory,
        "AdjustInventory" => AdjustInventory,
        "ReserveInventory" => ReserveInventory,
        "ReleaseInventory" => ReleaseInventory,
        "ScheduleShipment" => ScheduleShipment,
        "DispatchShipment" => DispatchShipment,
        "DeliverShipment" => DeliverShipment,
        "ReturnShipment" => ProcessReturn,
        "AssignRole" | "RevokeRole" => AccessAdminConsole,
        _ => return None,
    })
}

/// The permission a query requires, by the query's type name: the `RequiredPermission` each C#
/// query declares, for the queries this edition answers.
pub fn required_for_query(query_type: &str) -> Option<Permission> {
    match query_type {
        "ListOrders" | "GetOrderDetail" | "GetOrderHistory" => Some(Permission::ViewOrder),
        "GetAllInventoryDashboard" | "GetInventoryDashboardBySku" => {
            Some(Permission::ViewInventory)
        }
        "GetCustomerSummary" => Some(Permission::ViewCustomer),
        "GetOrderThroughput" => Some(Permission::ViewOrderThroughput),
        _ => None,
    }
}

/// Who a dispatch acts for, as the authorization rules see it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Principal {
    /// An operator's tool or a test seeding state: nothing is checked. C#'s
    /// `DispatchAuthorizationMode.None`.
    Unenforced,
    /// A signed-in user, with the roles the current-roles read model holds for them.
    User {
        actor_id: Uuid,
        roles: BTreeSet<Role>,
    },
    /// A workflow, acting under the System role.
    System,
}

impl Principal {
    /// The principal an actor dispatches as. A user's roles are read now, as C#'s
    /// `CurrentRolesPrincipalFactory` reads them for each request.
    pub(crate) async fn of<R: ReadModels>(
        authorization: AuthorizationMode,
        actor_id: Uuid,
        read_models: &R,
    ) -> Result<Self, BoxError> {
        Ok(match authorization {
            AuthorizationMode::Unenforced => Self::Unenforced,
            AuthorizationMode::SystemActor => Self::System,
            AuthorizationMode::AuthenticatedUser => Self::User {
                actor_id,
                roles: read_models.roles_for(actor_id).await?,
            },
        })
    }

    /// Whether the principal holds the permission. An unenforced principal holds every one.
    pub(crate) fn holds(&self, permission: Permission) -> bool {
        match self {
            Self::Unenforced => true,
            Self::User { roles, .. } => is_authorized(roles, permission),
            Self::System => granted_by(Role::System).contains(&permission),
        }
    }

    /// Whether the principal may touch a customer's order: C#'s `OrderCommandAuthorization`.
    /// Only a signed-in user is limited, and only one whose roles cannot view customers; such a
    /// user touches their own orders alone.
    pub(crate) fn may_touch_orders_of(&self, customer_id: Uuid) -> bool {
        match self {
            Self::User { actor_id, roles } => {
                *actor_id == customer_id || is_authorized(roles, Permission::ViewCustomer)
            }
            Self::Unenforced | Self::System => true,
        }
    }

    /// The customer whose orders alone the principal may see, if the principal is limited to
    /// one: a signed-in user whose roles cannot view customers.
    pub(crate) fn limited_to_customer(&self) -> Option<Uuid> {
        match self {
            Self::User { actor_id, roles } if !is_authorized(roles, Permission::ViewCustomer) => {
                Some(*actor_id)
            }
            _ => None,
        }
    }
}

/// The code of the refusal the order rules give a customer touching another customer's order,
/// which a dispatch answers as [`crate::DispatchError::Unauthorized`].
pub(crate) const FORBIDDEN: &str = "forbidden";

/// C#'s `UnauthorizedCommandException` message.
pub(crate) fn command_refusal(command_type: &str, permission: Permission) -> String {
    format!(
        "The principal is not authorized to dispatch '{command_type}'. \
         It requires permission '{permission}'."
    )
}

/// C#'s `UnauthorizedQueryException` message.
pub(crate) fn query_refusal(query_type: &str, permission: Permission) -> String {
    format!(
        "The principal is not authorized to run '{query_type}'. \
         It requires permission '{permission}'."
    )
}
