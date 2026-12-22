//! The answers the API sends, in the shapes C#'s Api sends them: members in C#'s order, JSON in
//! UTF-8 under C#'s Content-Type, and neither body nor Content-Type where C# sends none.

use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use commerce::{
    CustomerSummaryRow, DispatchError, InventoryDashboardRow, OrderDetailView, OrderHistoryView,
    OrderListRow, OrderSnapshot, OrderThroughputRow, QueryError, SubscriptionDecision,
};
use kernel::{Timestamp, error_chain};
use sales::OrderStatus;
use serde::Serialize;
use serde_json::value::RawValue;
use shared_kernel::Money;
use uuid::Uuid;

/// The Content-Type of every JSON answer, as ASP.NET Core writes it.
pub(crate) const JSON_CONTENT_TYPE: &str = "application/json; charset=utf-8";

/// An answer with no body.
pub(crate) fn empty(status: StatusCode) -> Response {
    status.into_response()
}

/// An answer whose body is `body` as JSON.
pub(crate) fn json(status: StatusCode, body: &impl Serialize) -> Response {
    match serde_json::to_vec(body) {
        Ok(bytes) => with_json(status, bytes),
        Err(error) => internal(&error),
    }
}

fn with_json(status: StatusCode, bytes: Vec<u8>) -> Response {
    (
        status,
        [(
            header::CONTENT_TYPE,
            HeaderValue::from_static(JSON_CONTENT_TYPE),
        )],
        bytes,
    )
        .into_response()
}

#[derive(Serialize)]
struct Problem<'a> {
    code: &'static str,
    message: &'a str,
}

/// A refusal with a stable code and C#'s message.
pub(crate) fn problem(status: StatusCode, code: &'static str, message: &str) -> Response {
    json(status, &Problem { code, message })
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Accepted {
    accepted_utc: Timestamp,
}

/// A command carried out, or replayed under its key: 202 with the time it was accepted.
pub(crate) fn accepted(at: Timestamp) -> Response {
    json(StatusCode::ACCEPTED, &Accepted { accepted_utc: at })
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct NotFound<'a> {
    code: &'static str,
    message: &'a str,
    aggregate_id: Uuid,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Concurrency<'a> {
    code: &'static str,
    message: &'a str,
    expected_version: u32,
}

/// ASP.NET Core's validation problem, as C#'s exception middleware writes it for a key that
/// breaks a key rule: a title and the messages by member, and nothing else.
#[derive(Serialize)]
struct ValidationProblem {
    title: &'static str,
    errors: KeyErrors,
}

#[derive(Serialize)]
struct KeyErrors {
    #[serde(rename = "IdempotencyKey")]
    idempotency_key: [String; 1],
}

/// The answer for a command that was not carried out, mapped as C#'s exception middleware maps
/// each exception.
pub(crate) fn command_refused(error: DispatchError) -> Response {
    let message = error.to_string();
    match error {
        DispatchError::Rejected { .. } => {
            problem(StatusCode::UNPROCESSABLE_ENTITY, "RULE_VIOLATED", &message)
        }
        DispatchError::NotFound { aggregate_id } => json(
            StatusCode::NOT_FOUND,
            &NotFound {
                code: "NOT_FOUND",
                message: &message,
                aggregate_id,
            },
        ),
        DispatchError::Concurrency {
            expected_version, ..
        } => json(
            StatusCode::CONFLICT,
            &Concurrency {
                code: "CONCURRENCY",
                message: &message,
                expected_version,
            },
        ),
        DispatchError::IdempotencyConflict { unverified, .. } => problem(
            StatusCode::CONFLICT,
            if unverified {
                "IDEMPOTENCY_UNVERIFIED"
            } else {
                "IDEMPOTENCY_CONFLICT"
            },
            &message,
        ),
        DispatchError::Unauthorized { .. } => problem(StatusCode::FORBIDDEN, "FORBIDDEN", &message),
        DispatchError::InvalidKey(_) => json(
            StatusCode::BAD_REQUEST,
            &ValidationProblem {
                title: "One or more validation errors occurred.",
                errors: KeyErrors {
                    idempotency_key: [message],
                },
            },
        ),
        DispatchError::Failed(source) => internal(&*source),
    }
}

/// The answer for a query that was not answered.
pub(crate) fn query_refused(error: QueryError) -> Response {
    match &error {
        QueryError::Unauthorized { message } => {
            problem(StatusCode::FORBIDDEN, "FORBIDDEN", message)
        }
        QueryError::HistoryTooLong => problem(
            StatusCode::UNPROCESSABLE_ENTITY,
            "HISTORY_TOO_LONG",
            &error.to_string(),
        ),
        // The client is sent to the event tools; the log says what they will find there.
        QueryError::HistoryIncomplete { stream, .. } => {
            tracing::warn!(%stream, error = %error_chain(&error), "an order's history could not be rebuilt");
            problem(
                StatusCode::UNPROCESSABLE_ENTITY,
                "HISTORY_INCOMPLETE",
                &error.to_string(),
            )
        }
        QueryError::Failed(source) => internal(&**source),
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Internal<'a> {
    code: &'static str,
    message: &'static str,
    trace_id: &'a str,
}

/// A failure the client cannot act on. The client gets C#'s generic answer and a trace id; the
/// log gets the error under the same id, so an operator can find one from the other.
pub(crate) fn internal(error: &(dyn std::error::Error + 'static)) -> Response {
    let trace_id = Uuid::new_v4().simple().to_string();
    tracing::error!(%trace_id, error = %error_chain(error), "a request failed");
    let body = Internal {
        code: "INTERNAL",
        message: "An error occurred. Please try again.",
        trace_id: &trace_id,
    };
    match serde_json::to_vec(&body) {
        Ok(bytes) => with_json(StatusCode::INTERNAL_SERVER_ERROR, bytes),
        Err(_) => empty(StatusCode::INTERNAL_SERVER_ERROR),
    }
}

/// One row of the order list as C# writes its `OrderListRow` record.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct OrderListAnswer {
    order_id: Uuid,
    customer_id: Uuid,
    /// The status by its number, as System.Text.Json writes an enum with no converter.
    status: u8,
    total: MoneyAnswer,
    placed_utc: Timestamp,
    last_updated_utc: Timestamp,
    is_returned: bool,
    returned_utc: Option<Timestamp>,
}

/// C#'s `Money` with its computed members, camelCase: the shape the Web host reads back.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct MoneyAnswer {
    /// The decimal's own text, scale included, as C# writes a `decimal`.
    amount: Box<RawValue>,
    currency: CurrencyAnswer,
    is_negative: bool,
    is_zero: bool,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct CurrencyAnswer {
    code: String,
    decimal_places: u32,
}

/// A page of the order list: 200 with its rows in the order the page holds them.
pub(crate) fn order_page(rows: &[OrderListRow]) -> Response {
    match rows.iter().map(order_row).collect::<Result<Vec<_>, _>>() {
        Ok(answers) => json(StatusCode::OK, &answers),
        Err(error) => internal(&error),
    }
}

fn order_row(row: &OrderListRow) -> Result<OrderListAnswer, serde_json::Error> {
    Ok(OrderListAnswer {
        order_id: row.order_id,
        customer_id: row.customer_id,
        status: status_number(row.status),
        total: money(&row.total)?,
        placed_utc: row.placed_utc,
        last_updated_utc: row.last_updated_utc,
        is_returned: row.is_returned,
        returned_utc: row.returned_utc,
    })
}

fn money(money: &Money) -> Result<MoneyAnswer, serde_json::Error> {
    Ok(MoneyAnswer {
        amount: RawValue::from_string(money.amount().to_string())?,
        currency: CurrencyAnswer {
            code: money.currency().to_string(),
            decimal_places: money.currency().decimal_places(),
        },
        is_negative: money.is_negative(),
        is_zero: money.is_zero(),
    })
}

/// One row of the inventory dashboard as C# writes its `InventoryDashboardRow` record.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct InventoryAnswer<'a> {
    inventory_id: Uuid,
    sku: &'a str,
    on_hand_quantity: i32,
    reserved_quantity: i32,
    last_updated_utc: Timestamp,
}

fn inventory_answer(row: &InventoryDashboardRow) -> InventoryAnswer<'_> {
    InventoryAnswer {
        inventory_id: row.inventory_id,
        sku: &row.sku,
        on_hand_quantity: row.on_hand_quantity,
        reserved_quantity: row.reserved_quantity,
        last_updated_utc: row.last_updated_utc,
    }
}

/// Every SKU on the inventory dashboard: 200 with the rows in the order they were read.
pub(crate) fn inventory_rows(rows: &[InventoryDashboardRow]) -> Response {
    let answers: Vec<InventoryAnswer<'_>> = rows.iter().map(inventory_answer).collect();
    json(StatusCode::OK, &answers)
}

/// One SKU's row: 200 with the row, or 404 with no body when the tenant lists no such SKU, as
/// C#'s endpoint answers a query whose result is null.
pub(crate) fn inventory_row(row: Option<&InventoryDashboardRow>) -> Response {
    match row {
        Some(row) => json(StatusCode::OK, &inventory_answer(row)),
        None => empty(StatusCode::NOT_FOUND),
    }
}

/// A customer's summary as C# writes its `CustomerSummaryRow` record.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct CustomerSummaryAnswer {
    customer_id: Uuid,
    order_count: i32,
    lifetime_value: MoneyAnswer,
    last_order_utc: Timestamp,
    last_updated_utc: Timestamp,
}

fn customer_summary_answer(
    row: &CustomerSummaryRow,
) -> Result<CustomerSummaryAnswer, serde_json::Error> {
    Ok(CustomerSummaryAnswer {
        customer_id: row.customer_id,
        order_count: row.order_count,
        lifetime_value: money(&row.lifetime_value)?,
        last_order_utc: row.last_order_utc,
        last_updated_utc: row.last_updated_utc,
    })
}

/// A customer's summary: 200 with it, or 404 with no body when the tenant has seen no placement
/// of theirs, as C#'s endpoint answers a query whose result is null.
pub(crate) fn customer_summary(row: Option<&CustomerSummaryRow>) -> Response {
    match row.map(customer_summary_answer) {
        Some(Ok(answer)) => json(StatusCode::OK, &answer),
        Some(Err(error)) => internal(&error),
        None => empty(StatusCode::NOT_FOUND),
    }
}

/// One second of the order throughput meter as C# writes its `OrderThroughputRow` record.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ThroughputAnswer {
    second_utc: Timestamp,
    count: i64,
}

fn throughput_answers(rows: &[OrderThroughputRow]) -> Vec<ThroughputAnswer> {
    rows.iter()
        .map(|row| ThroughputAnswer {
            second_utc: row.second_utc,
            count: row.count,
        })
        .collect()
}

/// The tenant's order throughput: 200 with its buckets in the order they were read, an empty
/// list for a tenant with none.
pub(crate) fn throughput_buckets(rows: &[OrderThroughputRow]) -> Response {
    json(StatusCode::OK, &throughput_answers(rows))
}

/// An order's detail as C# writes its `OrderDetailView`: the header, the lines and the timeline,
/// each row in its record's member order.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct OrderDetailAnswer<'a> {
    header: OrderHeaderAnswer<'a>,
    lines: Vec<OrderLineAnswer<'a>>,
    timeline: Vec<TimelineAnswer<'a>>,
}

/// C#'s `OrderDetailRow`. A member the order has not reached yet is null.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct OrderHeaderAnswer<'a> {
    order_id: Uuid,
    customer_id: Uuid,
    /// The status by its number, as System.Text.Json writes an enum with no converter.
    status: u8,
    placed_utc: Option<Timestamp>,
    shipped_utc: Option<Timestamp>,
    cancelled_utc: Option<Timestamp>,
    completed_utc: Option<Timestamp>,
    returned_utc: Option<Timestamp>,
    total: Option<MoneyAnswer>,
    shipping_address: Option<AddressAnswer<'a>>,
    last_updated_utc: Timestamp,
}

/// C#'s `Address`.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct AddressAnswer<'a> {
    street: &'a str,
    city: &'a str,
    postal_code: &'a str,
    country: &'a str,
}

/// C#'s `OrderDetailLineRow`.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct OrderLineAnswer<'a> {
    order_id: Uuid,
    line_id: Uuid,
    sku: &'a str,
    quantity: i32,
    unit_price: MoneyAnswer,
}

/// C#'s `OrderDetailTimelineRow`. The payload is a string holding the stored JSON, as C# hands
/// it on without parsing it.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct TimelineAnswer<'a> {
    order_id: Uuid,
    global_position: i64,
    event_type: &'a str,
    occurred_utc: Timestamp,
    payload: &'a str,
}

fn order_detail_answer(view: &OrderDetailView) -> Result<OrderDetailAnswer<'_>, serde_json::Error> {
    let header = &view.header;
    let address = header.shipping_address.as_ref();
    Ok(OrderDetailAnswer {
        header: OrderHeaderAnswer {
            order_id: header.order_id,
            customer_id: header.customer_id,
            status: status_number(header.status),
            placed_utc: header.placed_utc,
            shipped_utc: header.shipped_utc,
            cancelled_utc: header.cancelled_utc,
            completed_utc: header.completed_utc,
            returned_utc: header.returned_utc,
            total: header.total.as_ref().map(money).transpose()?,
            shipping_address: address.map(|address| AddressAnswer {
                street: &address.street,
                city: &address.city,
                postal_code: &address.postal_code,
                country: &address.country,
            }),
            last_updated_utc: header.last_updated_utc,
        },
        lines: view
            .lines
            .iter()
            .map(|line| {
                Ok(OrderLineAnswer {
                    order_id: line.order_id,
                    line_id: line.line_id,
                    sku: &line.sku,
                    quantity: line.quantity,
                    unit_price: money(&line.unit_price)?,
                })
            })
            .collect::<Result<_, serde_json::Error>>()?,
        timeline: view
            .timeline
            .iter()
            .map(|entry| TimelineAnswer {
                order_id: entry.order_id,
                global_position: entry.global_position,
                event_type: &entry.event_type,
                occurred_utc: entry.occurred_utc,
                payload: &entry.payload,
            })
            .collect(),
    })
}

/// An order's detail: 200 with it, or 404 with no body when the tenant holds no such order or
/// the user may not see it, as C#'s endpoint answers a query whose result is null.
pub(crate) fn order_detail(view: Option<&OrderDetailView>) -> Response {
    match view.map(order_detail_answer) {
        Some(Ok(answer)) => json(StatusCode::OK, &answer),
        Some(Err(error)) => internal(&error),
        None => empty(StatusCode::NOT_FOUND),
    }
}

/// An order's history as C#'s `OrderHistoryView` writes it. The stream for the event tools is
/// left out when the user is not given it, as C# leaves out a null `InspectionStreamId`.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct OrderHistoryAnswer<'a> {
    order_id: Uuid,
    steps: Vec<HistoryStepAnswer<'a>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    inspection_stream_id: Option<&'a str>,
}

/// C#'s `OrderHistoryStep`.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct HistoryStepAnswer<'a> {
    version: u32,
    occurred_utc: Timestamp,
    description: &'a str,
    snapshot: SnapshotAnswer<'a>,
    total: MoneyAnswer,
}

/// C#'s `OrderSnapshot`.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SnapshotAnswer<'a> {
    order_id: Uuid,
    customer_id: Uuid,
    /// The status by its number, as System.Text.Json writes an enum with no converter.
    status: u8,
    lines: Vec<SnapshotLineAnswer<'a>>,
    shipping_address: Option<AddressAnswer<'a>>,
}

/// C#'s `OrderLine`, with the subtotal it computes.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SnapshotLineAnswer<'a> {
    line_id: Uuid,
    sku: &'a str,
    quantity: i32,
    unit_price: MoneyAnswer,
    subtotal: MoneyAnswer,
}

fn order_history_answer(
    view: &OrderHistoryView,
) -> Result<OrderHistoryAnswer<'_>, serde_json::Error> {
    Ok(OrderHistoryAnswer {
        order_id: view.order_id,
        steps: view
            .steps
            .iter()
            .map(|step| {
                Ok(HistoryStepAnswer {
                    version: step.version,
                    occurred_utc: step.occurred_utc,
                    description: &step.description,
                    snapshot: snapshot_answer(&step.snapshot)?,
                    total: money(&step.total)?,
                })
            })
            .collect::<Result<_, serde_json::Error>>()?,
        inspection_stream_id: view
            .inspection_stream_id
            .as_ref()
            .map(|stream| stream.as_str()),
    })
}

fn snapshot_answer(snapshot: &OrderSnapshot) -> Result<SnapshotAnswer<'_>, serde_json::Error> {
    Ok(SnapshotAnswer {
        order_id: snapshot.order_id,
        customer_id: snapshot.customer_id,
        status: status_number(snapshot.status),
        lines: snapshot
            .lines
            .iter()
            .map(|line| {
                Ok(SnapshotLineAnswer {
                    line_id: line.line_id,
                    sku: &line.sku,
                    quantity: line.quantity,
                    unit_price: money(&line.unit_price)?,
                    subtotal: money(&line.subtotal)?,
                })
            })
            .collect::<Result<_, serde_json::Error>>()?,
        shipping_address: snapshot
            .shipping_address
            .as_ref()
            .map(|address| AddressAnswer {
                street: &address.street,
                city: &address.city,
                postal_code: &address.postal_code,
                country: &address.country,
            }),
    })
}

/// An order's history: 200 with it, or 404 with no body when the tenant holds no such order or
/// the user may not see it, as C#'s endpoint answers a query whose result is null.
pub(crate) fn order_history(view: Option<&OrderHistoryView>) -> Response {
    match view.map(order_history_answer) {
        Some(Ok(answer)) => json(StatusCode::OK, &answer),
        Some(Err(error)) => internal(&error),
        None => empty(StatusCode::NOT_FOUND),
    }
}

/// C#'s `SubscriptionAuthorizationResponse`. The tenant is left out of a denial rather than
/// written null, so every denial is the same bytes whatever its reason.
#[derive(Serialize)]
struct SubscriptionAnswer {
    allowed: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    tenant: Option<Uuid>,
}

pub(crate) fn subscription(decision: SubscriptionDecision) -> Response {
    let answer = match decision {
        SubscriptionDecision::Allowed { tenant } => SubscriptionAnswer {
            allowed: true,
            tenant: Some(tenant.as_uuid()),
        },
        SubscriptionDecision::Denied => SubscriptionAnswer {
            allowed: false,
            tenant: None,
        },
    };
    json(StatusCode::OK, &answer)
}

/// C#'s `OrderStatus` numbers its members in declaration order.
fn status_number(status: OrderStatus) -> u8 {
    match status {
        OrderStatus::Draft => 0,
        OrderStatus::Placed => 1,
        OrderStatus::Cancelled => 2,
        OrderStatus::Shipped => 3,
        OrderStatus::Completed => 4,
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]
mod tests {
    use std::str::FromStr;

    use rust_decimal::Decimal;
    use shared_kernel::Currency;

    use super::*;

    #[test]
    fn a_row_is_written_in_csharps_shape_and_member_order() {
        let row = OrderListRow {
            order_id: Uuid::from_str("6f2b1c1e-4b8a-4d6e-9a51-0c3f7d2e8a10").unwrap(),
            customer_id: Uuid::from_str("a1d4f7c2-93e5-4b0a-8c7d-2e6f1b9a3c55").unwrap(),
            status: OrderStatus::Shipped,
            total: Money::new(
                Decimal::from_str("-5.2500").unwrap(),
                Currency::new("BHD").unwrap(),
            ),
            placed_utc: Timestamp::parse("2026-03-14T10:00:00Z").unwrap(),
            last_updated_utc: Timestamp::parse("2026-03-14T10:05:00.123456Z").unwrap(),
            is_returned: false,
            returned_utc: None,
        };
        assert_eq!(
            serde_json::to_string(&order_row(&row).unwrap()).unwrap(),
            concat!(
                r#"{"orderId":"6f2b1c1e-4b8a-4d6e-9a51-0c3f7d2e8a10","#,
                r#""customerId":"a1d4f7c2-93e5-4b0a-8c7d-2e6f1b9a3c55","status":3,"#,
                r#""total":{"amount":-5.2500,"currency":{"code":"BHD","decimalPlaces":3},"#,
                r#""isNegative":true,"isZero":false},"placedUtc":"2026-03-14T10:00:00Z","#,
                r#""lastUpdatedUtc":"2026-03-14T10:05:00.123456Z","isReturned":false,"#,
                r#""returnedUtc":null}"#
            )
        );
    }

    #[test]
    fn an_inventory_row_is_written_in_csharps_shape_and_member_order() {
        let row = InventoryDashboardRow {
            inventory_id: Uuid::from_str("1f7a3c58-6e2d-4b90-8a41-c5d2e9f0b736").unwrap(),
            sku: "SKU-1500".to_owned(),
            on_hand_quantity: -2,
            reserved_quantity: 7,
            last_updated_utc: Timestamp::parse("2026-03-14T10:05:00.123456Z").unwrap(),
        };
        assert_eq!(
            serde_json::to_string(&inventory_answer(&row)).unwrap(),
            concat!(
                r#"{"inventoryId":"1f7a3c58-6e2d-4b90-8a41-c5d2e9f0b736","sku":"SKU-1500","#,
                r#""onHandQuantity":-2,"reservedQuantity":7,"#,
                r#""lastUpdatedUtc":"2026-03-14T10:05:00.123456Z"}"#
            )
        );
        let missing = inventory_row(None);
        assert_eq!(missing.status(), StatusCode::NOT_FOUND);
        assert!(missing.headers().get(header::CONTENT_TYPE).is_none());
    }

    #[test]
    fn a_customer_summary_is_written_in_csharps_shape_and_member_order() {
        let row = CustomerSummaryRow {
            customer_id: Uuid::from_str("a1d4f7c2-93e5-4b0a-8c7d-2e6f1b9a3c55").unwrap(),
            order_count: 0,
            lifetime_value: Money::new(
                Decimal::from_str("0.0000").unwrap(),
                Currency::new("JPY").unwrap(),
            ),
            last_order_utc: Timestamp::parse("2026-03-14T10:00:00Z").unwrap(),
            last_updated_utc: Timestamp::parse("2026-03-14T10:05:00.123456Z").unwrap(),
        };
        assert_eq!(
            serde_json::to_string(&customer_summary_answer(&row).unwrap()).unwrap(),
            concat!(
                r#"{"customerId":"a1d4f7c2-93e5-4b0a-8c7d-2e6f1b9a3c55","orderCount":0,"#,
                r#""lifetimeValue":{"amount":0.0000,"currency":{"code":"JPY","decimalPlaces":0},"#,
                r#""isNegative":false,"isZero":true},"lastOrderUtc":"2026-03-14T10:00:00Z","#,
                r#""lastUpdatedUtc":"2026-03-14T10:05:00.123456Z"}"#
            )
        );
        let missing = customer_summary(None);
        assert_eq!(missing.status(), StatusCode::NOT_FOUND);
        assert!(missing.headers().get(header::CONTENT_TYPE).is_none());
    }

    #[test]
    fn the_order_throughput_is_written_in_csharps_shape_and_member_order() {
        let rows = [
            OrderThroughputRow {
                second_utc: Timestamp::parse("2026-03-14T10:00:00Z").unwrap(),
                count: 5,
            },
            OrderThroughputRow {
                second_utc: Timestamp::MAX,
                count: i64::MAX,
            },
        ];
        assert_eq!(
            serde_json::to_string(&throughput_answers(&rows)).unwrap(),
            concat!(
                r#"[{"secondUtc":"2026-03-14T10:00:00Z","count":5},"#,
                r#"{"secondUtc":"9999-12-31T23:59:59.9999999Z","count":9223372036854775807}]"#
            )
        );
        assert_eq!(
            serde_json::to_string(&throughput_answers(&[])).unwrap(),
            "[]"
        );
        assert_eq!(throughput_buckets(&rows).status(), StatusCode::OK);
    }

    #[test]
    fn an_order_detail_is_written_in_csharps_shape_and_member_order() {
        let order_id = Uuid::from_str("6f2b1c1e-4b8a-4d6e-9a51-0c3f7d2e8a10").unwrap();
        let line_id = Uuid::from_str("9b7e2c4a-1f3d-4e58-a6b0-c2d8e4f61a37").unwrap();
        let usd = |amount: &str| Money::new(Decimal::from_str(amount).unwrap(), Currency::USD);
        let view = OrderDetailView {
            header: commerce::OrderDetailRow {
                order_id,
                customer_id: Uuid::from_str("a1d4f7c2-93e5-4b0a-8c7d-2e6f1b9a3c55").unwrap(),
                status: OrderStatus::Shipped,
                placed_utc: Some(Timestamp::parse("2026-03-14T10:03:00Z").unwrap()),
                shipped_utc: Some(Timestamp::parse("2026-03-14T10:05:00.123456Z").unwrap()),
                cancelled_utc: None,
                completed_utc: None,
                returned_utc: None,
                total: Some(usd("25.0000")),
                shipping_address: Some(shared_kernel::Address {
                    street: "1 Main Street".to_owned(),
                    city: "Springfield".to_owned(),
                    postal_code: "12345".to_owned(),
                    country: "US".to_owned(),
                }),
                last_updated_utc: Timestamp::MAX,
            },
            lines: vec![commerce::OrderDetailLineRow {
                order_id,
                line_id,
                sku: "SKU-1001".to_owned(),
                quantity: 2,
                unit_price: usd("12.5000"),
            }],
            timeline: vec![commerce::OrderDetailTimelineRow {
                order_id,
                global_position: 7,
                event_type: "OrderCompleted".to_owned(),
                occurred_utc: Timestamp::parse("2026-03-14T10:00:00Z").unwrap(),
                payload: r#"{"order_id": "6f2b1c1e-4b8a-4d6e-9a51-0c3f7d2e8a10"}"#.to_owned(),
            }],
        };
        assert_eq!(
            serde_json::to_string(&order_detail_answer(&view).unwrap()).unwrap(),
            concat!(
                r#"{"header":{"orderId":"6f2b1c1e-4b8a-4d6e-9a51-0c3f7d2e8a10","#,
                r#""customerId":"a1d4f7c2-93e5-4b0a-8c7d-2e6f1b9a3c55","status":3,"#,
                r#""placedUtc":"2026-03-14T10:03:00Z","shippedUtc":"2026-03-14T10:05:00.123456Z","#,
                r#""cancelledUtc":null,"completedUtc":null,"returnedUtc":null,"#,
                r#""total":{"amount":25.0000,"currency":{"code":"USD","decimalPlaces":2},"#,
                r#""isNegative":false,"isZero":false},"#,
                r#""shippingAddress":{"street":"1 Main Street","city":"Springfield","#,
                r#""postalCode":"12345","country":"US"},"#,
                r#""lastUpdatedUtc":"9999-12-31T23:59:59.9999999Z"},"#,
                r#""lines":[{"orderId":"6f2b1c1e-4b8a-4d6e-9a51-0c3f7d2e8a10","#,
                r#""lineId":"9b7e2c4a-1f3d-4e58-a6b0-c2d8e4f61a37","sku":"SKU-1001","quantity":2,"#,
                r#""unitPrice":{"amount":12.5000,"currency":{"code":"USD","decimalPlaces":2},"#,
                r#""isNegative":false,"isZero":false}}],"#,
                r#""timeline":[{"orderId":"6f2b1c1e-4b8a-4d6e-9a51-0c3f7d2e8a10","#,
                r#""globalPosition":7,"eventType":"OrderCompleted","#,
                r#""occurredUtc":"2026-03-14T10:00:00Z","#,
                r#""payload":"{\"order_id\": \"6f2b1c1e-4b8a-4d6e-9a51-0c3f7d2e8a10\"}"}]}"#
            )
        );
        let missing = order_detail(None);
        assert_eq!(missing.status(), StatusCode::NOT_FOUND);
        assert!(missing.headers().get(header::CONTENT_TYPE).is_none());
    }

    #[test]
    fn every_status_has_csharps_number() {
        let statuses = [
            OrderStatus::Draft,
            OrderStatus::Placed,
            OrderStatus::Cancelled,
            OrderStatus::Shipped,
            OrderStatus::Completed,
        ];
        let numbers: Vec<u8> = statuses.into_iter().map(status_number).collect();
        assert_eq!(numbers, [0, 1, 2, 3, 4]);
    }

    #[test]
    fn a_failure_answers_csharps_generic_body_with_a_trace_id() {
        let response = internal(&std::io::Error::other("the store is down"));
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(response.headers()[header::CONTENT_TYPE], JSON_CONTENT_TYPE);
    }
}
