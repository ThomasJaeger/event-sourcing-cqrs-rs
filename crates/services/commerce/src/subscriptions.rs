//! Whether a signed-in user may follow a resource's changes: C#'s `SubscriptionsEndpoint`, which
//! the Web host asks before it joins a page to the notifications the projections publish (ADR
//! 0012). The decision is the one a read of the resource runs under, so a page never follows a
//! change its user could not read. Pattern from Chapter 13.

use kernel::TenantId;
use kernel::codec::parse_hyphenated;

use crate::adapters::Adapters;
use crate::authorization::{Permission, Principal};
use crate::dispatch::Commerce;
use crate::queries::{QueryContext, QueryError};
use crate::read_models::ReadModels;

/// What a live page follows: C#'s `SubscriptionResourceType`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SubscriptionResource {
    /// One order's page, named by the order's id.
    Order,
    /// The inventory dashboard.
    Inventory,
    /// A customer's orders, named by the customer's id.
    CustomerOrders,
    /// The order throughput meter.
    OrderThroughput,
}

impl SubscriptionResource {
    /// The resource C# numbers `number`, if it numbers one. System.Text.Json writes an enum as
    /// its number, and `SubscriptionResourceType` numbers its members in the order they are
    /// declared.
    pub fn numbered(number: i32) -> Option<Self> {
        match number {
            0 => Some(Self::Order),
            1 => Some(Self::Inventory),
            2 => Some(Self::CustomerOrders),
            3 => Some(Self::OrderThroughput),
            _ => None,
        }
    }
}

/// A page's request to follow a resource: C#'s `SubscriptionAuthorizationRequest`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AuthorizeSubscription {
    pub resource: SubscriptionResource,
    /// The resource as the page names it: an order's or a customer's id, read in its hyphenated
    /// form alone, or a collection's name, which no decision reads.
    pub resource_id: String,
}

/// Whether the user may follow the resource.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SubscriptionDecision {
    /// They may, in this tenant. The Web host keys the page's notifications by it, so the tenant
    /// comes from here and never from the page.
    Allowed { tenant: TenantId },
    /// They may not. The decision carries no reason, so a customer cannot tell another
    /// customer's order from one that does not exist.
    Denied,
}

impl<A: Adapters> Commerce<A> {
    /// Whether the user may follow the resource's changes, decided as a read of the resource is
    /// authorized: the permission the read requires, and for a user limited to their own orders,
    /// ownership. A denial is an answer, not an error; the only errors are reads that fail.
    pub async fn authorize_subscription(
        &self,
        request: &AuthorizeSubscription,
        context: &QueryContext,
    ) -> Result<SubscriptionDecision, QueryError> {
        let read_models = self.adapters().read_models();
        let principal = Principal::of(context.authorization, context.actor_id, read_models)
            .await
            .map_err(QueryError::Failed)?;
        let allowed = match request.resource {
            SubscriptionResource::Order => {
                may_follow_order(
                    &principal,
                    &request.resource_id,
                    context.tenant,
                    read_models,
                )
                .await?
            }
            SubscriptionResource::Inventory => principal.holds(Permission::ViewInventory),
            SubscriptionResource::CustomerOrders => {
                may_follow_orders_of(&principal, &request.resource_id)
            }
            SubscriptionResource::OrderThroughput => {
                principal.holds(Permission::ViewOrderThroughput)
            }
        };
        Ok(if allowed {
            SubscriptionDecision::Allowed {
                tenant: context.tenant,
            }
        } else {
            SubscriptionDecision::Denied
        })
    }
}

// C#'s IsOrderSubscriptionAllowedAsync: the permission, then a pass for a user who may view
// customers, then the order's header for a user limited to their own orders. The header is read
// as the detail reads it, so a row the detail cannot read fails here too. An id that does not
// read names no order, and an order the tenant holds no header for is denied as another
// customer's is.
async fn may_follow_order<R: ReadModels>(
    principal: &Principal,
    resource_id: &str,
    tenant: TenantId,
    read_models: &R,
) -> Result<bool, QueryError> {
    if !principal.holds(Permission::ViewOrder) {
        return Ok(false);
    }
    let Some(customer) = principal.limited_to_customer() else {
        return Ok(true);
    };
    let Some(order_id) = parse_hyphenated(resource_id) else {
        return Ok(false);
    };
    let header = read_models
        .order_header(tenant, order_id)
        .await
        .map_err(QueryError::Failed)?;
    Ok(header.is_some_and(|header| header.customer_id == customer))
}

// C#'s IsCustomerOrdersSubscriptionAllowed: the same split, decided on the ids alone, because a
// customer's id is the id they sign in with.
fn may_follow_orders_of(principal: &Principal, resource_id: &str) -> bool {
    if !principal.holds(Permission::ViewOrder) {
        return false;
    }
    match principal.limited_to_customer() {
        None => true,
        Some(customer) => parse_hyphenated(resource_id) == Some(customer),
    }
}
