//! The API's five routes: the two catalogs, open to anyone, and the three gated doors, each
//! checked in the order C#'s Api checks it. Authentication runs first, as C#'s middleware runs it;
//! then the body binds, as a minimal API binds its parameters; then the endpoint checks what the
//! body asks.

use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use application::{AuthorizationMode, CommandContext};
use axum::body::{Body, HttpBody as _};
use axum::extract::{Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse as _, Response};
use commerce::{
    Adapters, AuthorizeSubscription, CommerceCommand, GetAllInventoryDashboard, GetCustomerSummary,
    GetInventoryDashboardBySku, GetOrderDetail, GetOrderHistory, GetOrderThroughput, ListOrders,
    QueryContext, SubscriptionDecision, SubscriptionResource,
};
use kernel::codec::hyphenated;
use kernel::{Clock, TenantId};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::value::RawValue;
use tokio::sync::SemaphorePermit;
use uuid::Uuid;

use crate::answers;
use crate::body::{self, Envelope, MAXIMUM_BODY_BYTES};
use crate::identity::{self, Unidentified};
use crate::web_json::{self, WebBody};
use crate::{Api, ApiError};

const IDEMPOTENCY_KEY_HEADER: &str = "idempotency-key";

/// How long a client may take to send a body once its headers are in. A command's body is a few
/// hundred bytes, so a client still sending after this long is stalled or hostile.
const BODY_READ_TIMEOUT: Duration = Duration::from_secs(30);

/// The service a command entered through, as its events record it.
const SOURCE: &str = "Api";

/// The commands a signed-in user sends, sorted as the catalog lists them. A workflow's, a
/// timeout's and an operator's commands enter by other doors, so this one does not serve them,
/// as C#'s Api registry does not (ADR 0010).
pub(crate) const SERVED_COMMANDS: [&str; 14] = [
    "AddOrderLine",
    "AdjustInventory",
    "CancelOrder",
    "CreateInventory",
    "DeliverShipment",
    "DispatchShipment",
    "DraftOrder",
    "MarkOrderCompleted",
    "PlaceOrder",
    "RefundPayment",
    "RemoveOrderLine",
    "ReturnShipment",
    "SetOrderShippingAddress",
    "ShipOrder",
];

/// The queries this door answers, sorted as the catalog lists them: every query C#'s Api serves.
pub(crate) const SERVED_QUERIES: [&str; 7] = [
    GetAllInventoryDashboard::QUERY_TYPE,
    GetCustomerSummary::QUERY_TYPE,
    GetInventoryDashboardBySku::QUERY_TYPE,
    GetOrderDetail::QUERY_TYPE,
    GetOrderHistory::QUERY_TYPE,
    GetOrderThroughput::QUERY_TYPE,
    ListOrders::QUERY_TYPE,
];

/// GET /commands: the type names POST /commands serves.
pub(crate) async fn command_catalog() -> Response {
    answers::json(StatusCode::OK, &SERVED_COMMANDS)
}

/// GET /queries: the type names POST /queries serves.
pub(crate) async fn query_catalog() -> Response {
    answers::json(StatusCode::OK, &SERVED_QUERIES)
}

/// Any method a catalog's path does not serve. HEAD is one: ASP.NET Core answers it only where a
/// route names it, and these routes do not.
pub(crate) async fn method_not_allowed() -> Response {
    (
        StatusCode::METHOD_NOT_ALLOWED,
        [(header::ALLOW, "GET, POST")],
    )
        .into_response()
}

/// Any method but POST on the subscription check's path, HEAD included.
pub(crate) async fn post_only() -> Response {
    (StatusCode::METHOD_NOT_ALLOWED, [(header::ALLOW, "POST")]).into_response()
}

/// POST /commands: one command, carried out under the client's key.
pub(crate) async fn send_command<A: Adapters>(
    State(api): State<Arc<Api<A>>>,
    request: Request,
) -> Response {
    let (parts, body) = request.into_parts();
    let gated = match open(&api, &parts.headers, body).await {
        Ok(gated) => gated,
        Err(refused) => return refused,
    };
    let Some(envelope) = body::envelope(&gated.text) else {
        return answers::empty(StatusCode::BAD_REQUEST);
    };
    let key = match identity::header_text(&parts.headers, IDEMPOTENCY_KEY_HEADER) {
        Ok(Some(key)) if !is_blank(&key) => key,
        Ok(_) => {
            return answers::problem(
                StatusCode::BAD_REQUEST,
                "MISSING_IDEMPOTENCY_KEY",
                "The Idempotency-Key header is required.",
            );
        }
        Err(Unidentified::NotUtf8 | Unidentified::Unauthenticated) => {
            return answers::empty(StatusCode::BAD_REQUEST);
        }
    };
    let command = match served_command(envelope) {
        Ok(command) => command,
        Err(refused) => return refused,
    };
    let context = CommandContext {
        command_id: Uuid::new_v4(),
        correlation_id: Uuid::new_v4(),
        actor_id: gated.actor,
        source: SOURCE.to_owned(),
        tenant: TenantId::DEFAULT,
        authorization: AuthorizationMode::AuthenticatedUser,
        key: None,
    };
    let _permit = match admitted(&api).await {
        Ok(permit) => permit,
        Err(refused) => return refused,
    };
    match api.commerce.dispatch_keyed(command, context, &key).await {
        Ok(_) => answers::accepted(api.commerce.adapters().clock().now()),
        Err(error) => answers::command_refused(error),
    }
}

/// POST /queries: one query, answered for the signed-in user.
pub(crate) async fn ask_query<A: Adapters>(
    State(api): State<Arc<Api<A>>>,
    request: Request,
) -> Response {
    let (parts, body) = request.into_parts();
    let gated = match open(&api, &parts.headers, body).await {
        Ok(gated) => gated,
        Err(refused) => return refused,
    };
    let Some(envelope) = body::envelope(&gated.text) else {
        return answers::empty(StatusCode::BAD_REQUEST);
    };
    let query = match served_query(envelope) {
        Ok(query) => query,
        Err(refused) => return refused,
    };
    let context = QueryContext {
        actor_id: gated.actor,
        tenant: TenantId::DEFAULT,
        authorization: AuthorizationMode::AuthenticatedUser,
    };
    let _permit = match admitted(&api).await {
        Ok(permit) => permit,
        Err(refused) => return refused,
    };
    let answered = match query {
        ServedQuery::ListOrders(query) => api
            .commerce
            .list_orders(query, &context)
            .await
            .map(|rows| answers::order_page(&rows)),
        ServedQuery::AllInventory => api
            .commerce
            .get_all_inventory_dashboard(GetAllInventoryDashboard, &context)
            .await
            .map(|rows| answers::inventory_rows(&rows)),
        ServedQuery::InventoryBySku(query) => api
            .commerce
            .get_inventory_dashboard_by_sku(&query, &context)
            .await
            .map(|row| answers::inventory_row(row.as_ref())),
        ServedQuery::CustomerSummary(query) => api
            .commerce
            .get_customer_summary(query, &context)
            .await
            .map(|row| answers::customer_summary(row.as_ref())),
        ServedQuery::OrderThroughput => api
            .commerce
            .get_order_throughput(GetOrderThroughput, &context)
            .await
            .map(|rows| answers::throughput_buckets(&rows)),
        ServedQuery::OrderDetail(query) => api
            .commerce
            .get_order_detail(query, &context)
            .await
            .map(|view| answers::order_detail(view.as_ref())),
        ServedQuery::OrderHistory(query) => api
            .commerce
            .get_order_history(query, &context)
            .await
            .map(|view| answers::order_history(view.as_ref())),
    };
    answered.unwrap_or_else(answers::query_refused)
}

/// POST /subscriptions/authorize: whether the signed-in user may follow a resource's changes. The
/// Web host asks before it joins a page to the notifications the projections publish, and joins
/// it under the tenant this answers (ADR 0012).
pub(crate) async fn authorize_subscription<A: Adapters>(
    State(api): State<Arc<Api<A>>>,
    request: Request,
) -> Response {
    let (parts, body) = request.into_parts();
    let gated = match open(&api, &parts.headers, body).await {
        Ok(gated) => gated,
        Err(refused) => return refused,
    };
    let Some(SubscriptionPayload {
        resource_type,
        resource_id,
    }) = serde_json::from_str::<&RawValue>(&gated.text)
        .ok()
        .and_then(|body| web_json::read(body).ok())
    else {
        return answers::empty(StatusCode::BAD_REQUEST);
    };
    // C# decides a number its enum does not name with its switch's discard arm, after it has read
    // the user's roles. The answer is the same denial unless that read fails.
    let Some(resource) = SubscriptionResource::numbered(resource_type) else {
        return answers::subscription(SubscriptionDecision::Denied);
    };
    let context = QueryContext {
        actor_id: gated.actor,
        tenant: TenantId::DEFAULT,
        authorization: AuthorizationMode::AuthenticatedUser,
    };
    let _permit = match admitted(&api).await {
        Ok(permit) => permit,
        Err(refused) => return refused,
    };
    let request = AuthorizeSubscription {
        resource,
        resource_id,
    };
    match api
        .commerce
        .authorize_subscription(&request, &context)
        .await
    {
        Ok(decision) => answers::subscription(decision),
        Err(error) => answers::query_refused(error),
    }
}

/// The subscription check's body as C# binds its record, but stricter: both members required and
/// neither null, the resource type a whole number and the id a string (ADR 0012).
#[derive(Deserialize)]
struct SubscriptionPayload {
    resource_type: i32,
    resource_id: String,
}

/// A gated request past its authentication and its body: the actor it is signed for, and the
/// body's JSON text.
struct Gated {
    actor: Uuid,
    text: String,
}

/// Authenticates a gated request and reads its body. 401 for a request with no signed identity,
/// 415 for a body that is not JSON in UTF-8, 413 for one too large to read, 408 for one that
/// stalls, and 400 for a header or a body that does not read. None of them has a body.
async fn open<A: Adapters>(
    api: &Api<A>,
    headers: &HeaderMap,
    body: Body,
) -> Result<Gated, Response> {
    let actor = identity::actor_of(&api.signing_key, headers).map_err(|unidentified| {
        answers::empty(match unidentified {
            Unidentified::Unauthenticated => StatusCode::UNAUTHORIZED,
            Unidentified::NotUtf8 => StatusCode::BAD_REQUEST,
        })
    })?;
    match identity::header_text(headers, header::CONTENT_TYPE.as_str()) {
        Ok(Some(content_type)) if body::is_json_in_utf8(&content_type) => {}
        Ok(_) => return Err(answers::empty(StatusCode::UNSUPPORTED_MEDIA_TYPE)),
        Err(_) => return Err(answers::empty(StatusCode::BAD_REQUEST)),
    }
    let bytes = read_body(headers, body).await?;
    let text = body::json_text(&bytes)
        .ok_or_else(|| answers::empty(StatusCode::BAD_REQUEST))?
        .to_owned();
    Ok(Gated { actor, text })
}

/// The body's bytes, refused past [`MAXIMUM_BODY_BYTES`] or [`BODY_READ_TIMEOUT`].
async fn read_body(headers: &HeaderMap, body: Body) -> Result<Vec<u8>, Response> {
    let declared = headers
        .get(header::CONTENT_LENGTH)
        .and_then(|length| length.to_str().ok()?.parse::<u64>().ok());
    if declared.is_some_and(|length| length > MAXIMUM_BODY_BYTES as u64) {
        return Err(answers::empty(StatusCode::PAYLOAD_TOO_LARGE));
    }
    match tokio::time::timeout(BODY_READ_TIMEOUT, collect(body)).await {
        Ok(Ok(bytes)) => Ok(bytes),
        Ok(Err(Unread::TooLarge)) => Err(answers::empty(StatusCode::PAYLOAD_TOO_LARGE)),
        Ok(Err(Unread::Broken)) => Err(answers::empty(StatusCode::BAD_REQUEST)),
        Err(_elapsed) => Err(answers::empty(StatusCode::REQUEST_TIMEOUT)),
    }
}

enum Unread {
    TooLarge,
    Broken,
}

async fn collect(mut body: Body) -> Result<Vec<u8>, Unread> {
    let mut bytes = Vec::new();
    while let Some(frame) =
        std::future::poll_fn(|context| Pin::new(&mut body).poll_frame(context)).await
    {
        let Ok(data) = frame.map_err(|_| Unread::Broken)?.into_data() else {
            continue;
        };
        if bytes.len() + data.len() > MAXIMUM_BODY_BYTES {
            return Err(Unread::TooLarge);
        }
        bytes.extend_from_slice(&data);
    }
    Ok(bytes)
}

/// The command an envelope names, if this door serves it and its payload reads.
fn served_command(envelope: Envelope<'_>) -> Result<CommerceCommand, Response> {
    let command_type = named_type(envelope.type_name, "command")?;
    if !SERVED_COMMANDS.contains(&command_type.as_str()) {
        return Err(unknown_type(&command_type, "command"));
    }
    envelope
        .payload
        .and_then(|payload| CommerceCommand::decode(&command_type, WebBody(payload)).ok())
        .ok_or_else(|| malformed_payload(&command_type))
}

/// A query this door serves, read from its envelope.
enum ServedQuery {
    ListOrders(ListOrders),
    AllInventory,
    InventoryBySku(GetInventoryDashboardBySku),
    CustomerSummary(GetCustomerSummary),
    OrderThroughput,
    OrderDetail(GetOrderDetail),
    OrderHistory(GetOrderHistory),
}

/// `ListOrders`'s payload as C# binds its record: a member left out reads as zero.
#[derive(Deserialize)]
struct ListOrdersPayload {
    #[serde(default)]
    offset: i32,
    #[serde(default)]
    limit: i32,
}

/// The payload of a query with no members: any object, its members ignored, as C# binds a
/// record that has none.
#[derive(Deserialize)]
struct NoMembers {}

/// `GetInventoryDashboardBySku`'s payload. C# binds a SKU left out or null as null and fails
/// in its store, so here the SKU is required (ADR 0011).
#[derive(Deserialize)]
struct BySkuPayload {
    sku: String,
}

/// `GetCustomerSummary`'s payload. C# binds a customer left out as the empty Guid and answers
/// 404, so here the customer is required (ADR 0011), and read in its hyphenated form alone, as a
/// command's Guids are.
#[derive(Deserialize)]
struct CustomerPayload {
    #[serde(deserialize_with = "hyphenated")]
    customer_id: Uuid,
}

/// The payload of `GetOrderDetail` and `GetOrderHistory`. C# binds an order left out as the empty
/// Guid and answers 404, so here the order is required, as `GetCustomerSummary`'s customer is
/// (ADR 0011), and read in its hyphenated form alone, as a command's Guids are.
#[derive(Deserialize)]
struct OrderPayload {
    #[serde(deserialize_with = "hyphenated")]
    order_id: Uuid,
}

/// The query an envelope names, if this door serves it and its payload reads.
fn served_query(envelope: Envelope<'_>) -> Result<ServedQuery, Response> {
    let query_type = named_type(envelope.type_name, "query")?;
    let malformed = || malformed_payload(&query_type);
    match query_type.as_str() {
        ListOrders::QUERY_TYPE => {
            let payload: ListOrdersPayload = payload(envelope.payload).ok_or_else(malformed)?;
            Ok(ServedQuery::ListOrders(ListOrders {
                offset: payload.offset,
                limit: payload.limit,
            }))
        }
        GetAllInventoryDashboard::QUERY_TYPE => {
            let NoMembers {} = payload(envelope.payload).ok_or_else(malformed)?;
            Ok(ServedQuery::AllInventory)
        }
        GetInventoryDashboardBySku::QUERY_TYPE => {
            let BySkuPayload { sku } = payload(envelope.payload).ok_or_else(malformed)?;
            Ok(ServedQuery::InventoryBySku(GetInventoryDashboardBySku {
                sku,
            }))
        }
        GetCustomerSummary::QUERY_TYPE => {
            let CustomerPayload { customer_id } =
                payload(envelope.payload).ok_or_else(malformed)?;
            Ok(ServedQuery::CustomerSummary(GetCustomerSummary {
                customer_id,
            }))
        }
        GetOrderThroughput::QUERY_TYPE => {
            let NoMembers {} = payload(envelope.payload).ok_or_else(malformed)?;
            Ok(ServedQuery::OrderThroughput)
        }
        GetOrderDetail::QUERY_TYPE => {
            let OrderPayload { order_id } = payload(envelope.payload).ok_or_else(malformed)?;
            Ok(ServedQuery::OrderDetail(GetOrderDetail { order_id }))
        }
        GetOrderHistory::QUERY_TYPE => {
            let OrderPayload { order_id } = payload(envelope.payload).ok_or_else(malformed)?;
            Ok(ServedQuery::OrderHistory(GetOrderHistory { order_id }))
        }
        _ => Err(unknown_type(&query_type, "query")),
    }
}

/// A query's payload read as C# reads it, if it is there and reads.
fn payload<T: DeserializeOwned>(payload: Option<&RawValue>) -> Option<T> {
    payload.and_then(|payload| web_json::read::<T>(payload).ok())
}

/// The envelope's type, unless it is missing or blank.
fn named_type(type_name: Option<String>, kind: &str) -> Result<String, Response> {
    type_name.filter(|name| !is_blank(name)).ok_or_else(|| {
        answers::problem(
            StatusCode::BAD_REQUEST,
            "MISSING_TYPE",
            &format!("The {kind} envelope's type is required."),
        )
    })
}

fn unknown_type(type_name: &str, kind: &str) -> Response {
    answers::problem(
        StatusCode::BAD_REQUEST,
        "UNKNOWN_TYPE",
        &format!("'{type_name}' is not a known {kind} type."),
    )
}

fn malformed_payload(type_name: &str) -> Response {
    answers::problem(
        StatusCode::BAD_REQUEST,
        "MALFORMED_PAYLOAD",
        &format!("The payload could not be read as '{type_name}'."),
    )
}

/// .NET's `string.IsNullOrWhiteSpace` for a string that is there: `char::is_whitespace` and
/// .NET's `char.IsWhiteSpace` test the same Unicode White_Space set.
fn is_blank(text: &str) -> bool {
    text.chars().all(char::is_whitespace)
}

/// A place among the requests the API carries out at once, waited for (ADR 0010).
async fn admitted<A: Adapters>(api: &Api<A>) -> Result<SemaphorePermit<'_>, Response> {
    api.in_flight
        .acquire()
        .await
        .map_err(|closed| answers::internal(&ApiError::Closed(closed)))
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]
mod tests {
    use super::*;

    #[test]
    fn the_catalog_is_sorted_and_every_command_in_it_decodes() {
        let mut sorted = SERVED_COMMANDS;
        sorted.sort_unstable();
        assert_eq!(sorted, SERVED_COMMANDS);
        let known: Vec<&str> = CommerceCommand::command_types().collect();
        for command_type in SERVED_COMMANDS {
            assert!(
                known.contains(&command_type),
                "{command_type} is not in the catalog"
            );
        }
    }

    #[test]
    fn the_query_catalog_is_sorted_and_every_query_in_it_declares_a_permission() {
        let mut sorted = SERVED_QUERIES;
        sorted.sort_unstable();
        assert_eq!(sorted, SERVED_QUERIES);
        for query_type in SERVED_QUERIES {
            assert!(
                commerce::required_for_query(query_type).is_some(),
                "{query_type} declares no permission"
            );
        }
    }

    #[test]
    fn blank_is_dotnet_whitespace() {
        for blank in ["", " ", "\t\r\n", "\u{a0}\u{2003}\u{3000}", "\u{85}"] {
            assert!(is_blank(blank), "{blank:?} is not blank");
        }
        for text in ["a", " a ", "\u{200b}"] {
            assert!(!is_blank(text), "{text:?} is blank");
        }
    }
}
