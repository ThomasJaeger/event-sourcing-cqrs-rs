//! The routes over the commerce service in memory: what the spec's exchanges cannot carry. A
//! body too large to read, one that stalls and one that breaks; header values that are not
//! UTF-8; and headers sent more than once. None of it needs a database.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use std::convert::Infallible;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use access::{AssignRole, Role, UserRolesCommand};
use api::{Api, SigningKey, router};
use application::{AuthorizationMode, CommandContext};
use axum::Router;
use axum::body::{Body, Bytes, HttpBody};
use axum::http::{HeaderValue, Request, StatusCode, header, request};
use commerce::{Commerce, CommerceCommand, InMemoryAdapters};
use hyper::body::Frame;
use kernel::{Clock, EventStore as _, RelayedEvent, TenantId, Timestamp};
use tower::ServiceExt as _;
use uuid::Uuid;

const SECRET: &str = "api-route-tests-forwarded-identity-secret";

const ADMIN: Uuid = Uuid::from_u128(0x0a9f_7c2e_4d6b_4c1a_9f3e_2b8d_5e7a_1c40);

const CREATE_INVENTORY: &str = r#"{"type":"CreateInventory","payload":{"inventoryId":"4e1c9b72-3a5d-4f80-9c6e-2b7d8a1f5e34","sku":"SKU-1"}}"#;

#[derive(Clone, Copy, Debug)]
struct FixedClock;

impl Clock for FixedClock {
    fn now(&self) -> Timestamp {
        Timestamp::parse("2026-03-14T10:00:00Z").unwrap()
    }
}

/// The API over a commerce service in memory, in which [`ADMIN`] holds the Admin role.
async fn shop() -> (Router, SigningKey) {
    let commerce = Commerce::new(InMemoryAdapters::new(FixedClock));
    let operator = CommandContext {
        command_id: Uuid::new_v4(),
        correlation_id: Uuid::new_v4(),
        actor_id: Uuid::new_v4(),
        source: "AdminConsole".to_owned(),
        tenant: TenantId::DEFAULT,
        authorization: AuthorizationMode::Unenforced,
        key: None,
    };
    let assign = UserRolesCommand::AssignRole(AssignRole {
        user_id: ADMIN,
        role: Role::Admin,
    });
    commerce
        .dispatch(CommerceCommand::UserRoles(assign), &operator)
        .await
        .unwrap();
    for event in commerce.adapters().store.read_all(0, 100).await.unwrap() {
        commerce.deliver(&RelayedEvent::from(event)).await.unwrap();
    }
    let key = SigningKey::from_secret(Some(SECRET)).unwrap();
    (router(Api::new(commerce, key.clone())), key)
}

/// A JSON command signed for [`ADMIN`] under `key`.
fn command(key: &SigningKey, idempotency_key: &str) -> request::Builder {
    identified(key)
        .method("POST")
        .uri("/commands")
        .header(header::CONTENT_TYPE, "application/json")
        .header("Idempotency-Key", idempotency_key)
}

fn identified(key: &SigningKey) -> request::Builder {
    let identity = format!("{};Admin", ADMIN.simple());
    Request::builder()
        .header("X-Forwarded-Identity-Signature", key.sign(&identity))
        .header("X-Forwarded-Identity", identity)
}

struct Answer {
    status: StatusCode,
    content_type: Option<HeaderValue>,
    body: String,
}

async fn send(app: &Router, request: Request<Body>) -> Answer {
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let content_type = response.headers().get(header::CONTENT_TYPE).cloned();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    Answer {
        status,
        content_type,
        body: String::from_utf8(body.to_vec()).unwrap(),
    }
}

fn assert_empty(answer: &Answer, status: StatusCode) {
    assert_eq!(answer.status, status, "{}", answer.body);
    assert_eq!(answer.body, "");
    assert_eq!(answer.content_type, None);
}

#[tokio::test]
async fn a_command_is_carried_out_and_its_key_replays_it() {
    let (app, key) = shop().await;

    let accepted = send(
        &app,
        command(&key, "create")
            .body(Body::from(CREATE_INVENTORY))
            .unwrap(),
    )
    .await;
    assert_eq!(accepted.status, StatusCode::ACCEPTED, "{}", accepted.body);
    assert_eq!(accepted.body, r#"{"acceptedUtc":"2026-03-14T10:00:00Z"}"#);
    assert_eq!(
        accepted.content_type.unwrap(),
        "application/json; charset=utf-8"
    );

    let replayed = send(
        &app,
        command(&key, "create")
            .body(Body::from(CREATE_INVENTORY))
            .unwrap(),
    )
    .await;
    assert_eq!(replayed.status, StatusCode::ACCEPTED, "{}", replayed.body);

    let other = CREATE_INVENTORY.replace("SKU-1", "SKU-2");
    let conflict = send(
        &app,
        command(&key, "create").body(Body::from(other)).unwrap(),
    )
    .await;
    assert_eq!(conflict.status, StatusCode::CONFLICT);
    assert_eq!(
        conflict.body,
        r#"{"code":"IDEMPOTENCY_CONFLICT","message":"This key belongs to a different request. Use a new key for a new operation."}"#
    );
}

#[tokio::test]
async fn a_key_sent_on_two_lines_is_the_lines_joined_with_a_comma() {
    let (app, key) = shop().await;
    let two_lines = command(&key, "first")
        .header("Idempotency-Key", "second")
        .body(Body::from(CREATE_INVENTORY))
        .unwrap();
    assert_eq!(send(&app, two_lines).await.status, StatusCode::ACCEPTED);

    let other = CREATE_INVENTORY.replace("SKU-1", "SKU-2");
    let joined = send(
        &app,
        command(&key, "first,second")
            .body(Body::from(other))
            .unwrap(),
    )
    .await;
    assert_eq!(joined.status, StatusCode::CONFLICT, "{}", joined.body);
}

#[tokio::test]
async fn an_identity_sent_on_two_lines_is_signed_as_the_lines_joined() {
    let (app, key) = shop().await;
    let identity = format!("{};Admin", ADMIN.simple());
    let split = Request::builder()
        .method("POST")
        .uri("/queries")
        .header(header::CONTENT_TYPE, "application/json")
        .header("X-Forwarded-Identity", identity.as_str())
        .header("X-Forwarded-Identity", "Support")
        .header(
            "X-Forwarded-Identity-Signature",
            key.sign(&format!("{identity},Support")),
        )
        .body(Body::from(r#"{"type":"ListOrders","payload":{}}"#))
        .unwrap();
    let answer = send(&app, split).await;
    assert_eq!(answer.status, StatusCode::OK, "{}", answer.body);
    assert_eq!(answer.body, "[]");

    let first_line_signed = Request::builder()
        .method("POST")
        .uri("/queries")
        .header(header::CONTENT_TYPE, "application/json")
        .header("X-Forwarded-Identity", identity.as_str())
        .header("X-Forwarded-Identity", "Support")
        .header("X-Forwarded-Identity-Signature", key.sign(&identity))
        .body(Body::from(r#"{"type":"ListOrders","payload":{}}"#))
        .unwrap();
    assert_empty(
        &send(&app, first_line_signed).await,
        StatusCode::UNAUTHORIZED,
    );
}

#[tokio::test]
async fn a_content_type_sent_on_two_lines_is_not_json() {
    let (app, key) = shop().await;
    let request = command(&key, "two-types")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(CREATE_INVENTORY))
        .unwrap();
    assert_empty(
        &send(&app, request).await,
        StatusCode::UNSUPPORTED_MEDIA_TYPE,
    );
}

#[tokio::test]
async fn a_header_the_api_reads_that_is_not_utf8_is_a_bad_request() {
    let (app, key) = shop().await;
    let not_utf8 = HeaderValue::from_bytes(b"caf\xe9").unwrap();

    let identity = Request::builder()
        .method("POST")
        .uri("/commands")
        .header("X-Forwarded-Identity", not_utf8.clone())
        .header("X-Forwarded-Identity-Signature", "AAAA")
        .body(Body::from(CREATE_INVENTORY))
        .unwrap();
    assert_empty(&send(&app, identity).await, StatusCode::BAD_REQUEST);

    let content_type = identified(&key)
        .method("POST")
        .uri("/commands")
        .header(header::CONTENT_TYPE, not_utf8.clone())
        .header("Idempotency-Key", "k")
        .body(Body::from(CREATE_INVENTORY))
        .unwrap();
    assert_empty(&send(&app, content_type).await, StatusCode::BAD_REQUEST);

    let idempotency_key = identified(&key)
        .method("POST")
        .uri("/commands")
        .header(header::CONTENT_TYPE, "application/json")
        .header("Idempotency-Key", not_utf8)
        .body(Body::from(CREATE_INVENTORY))
        .unwrap();
    assert_empty(&send(&app, idempotency_key).await, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn a_body_declared_larger_than_the_limit_is_refused_unread() {
    let (app, key) = shop().await;
    let request = command(&key, "declared")
        .header(header::CONTENT_LENGTH, "30000001")
        .body(Body::new(Endless(Bytes::from_static(b" "))))
        .unwrap();
    assert_empty(&send(&app, request).await, StatusCode::PAYLOAD_TOO_LARGE);
}

#[tokio::test]
async fn a_body_that_grows_past_the_limit_is_refused() {
    let (app, key) = shop().await;
    let megabyte = Bytes::from(vec![b' '; 1 << 20]);
    let request = command(&key, "streamed")
        .body(Body::new(Endless(megabyte)))
        .unwrap();
    assert_empty(&send(&app, request).await, StatusCode::PAYLOAD_TOO_LARGE);
}

#[tokio::test]
async fn a_body_at_the_limit_is_read() {
    let (app, key) = shop().await;
    let padded = format!(
        "{CREATE_INVENTORY}{}",
        " ".repeat(30_000_000 - CREATE_INVENTORY.len())
    );
    assert_eq!(padded.len(), 30_000_000);
    let request = command(&key, "at-the-limit")
        .body(Body::from(padded))
        .unwrap();
    let answer = send(&app, request).await;
    assert_eq!(answer.status, StatusCode::ACCEPTED, "{}", answer.body);
}

#[tokio::test(start_paused = true)]
async fn a_body_that_stalls_times_out() {
    let (app, key) = shop().await;
    let started = tokio::time::Instant::now();
    let request = command(&key, "stalled").body(Body::new(Stalled)).unwrap();
    assert_empty(&send(&app, request).await, StatusCode::REQUEST_TIMEOUT);
    assert!(started.elapsed() >= Duration::from_secs(30));
}

#[tokio::test]
async fn a_body_that_breaks_is_a_bad_request() {
    let (app, key) = shop().await;
    let request = command(&key, "broken").body(Body::new(Broken)).unwrap();
    assert_empty(&send(&app, request).await, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn head_and_other_methods_are_not_allowed() {
    let (app, _) = shop().await;
    for (method, path, allowed) in [
        ("HEAD", "/commands", "GET, POST"),
        ("HEAD", "/queries", "GET, POST"),
        ("PATCH", "/commands", "GET, POST"),
        ("DELETE", "/queries", "GET, POST"),
        ("GET", "/subscriptions/authorize", "POST"),
        ("HEAD", "/subscriptions/authorize", "POST"),
        ("PUT", "/subscriptions/authorize", "POST"),
    ] {
        let request = Request::builder()
            .method(method)
            .uri(path)
            .body(Body::empty())
            .unwrap();
        let response = app.clone().oneshot(request).await.unwrap();
        assert_eq!(
            response.status(),
            StatusCode::METHOD_NOT_ALLOWED,
            "{method} {path}"
        );
        assert_eq!(
            response.headers()[header::ALLOW],
            allowed,
            "{method} {path}"
        );
    }
}

/// A body that sends the same bytes again and again and never ends.
struct Endless(Bytes);

impl HttpBody for Endless {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        Poll::Ready(Some(Ok(Frame::data(self.0.clone()))))
    }
}

/// A body whose client stopped sending.
struct Stalled;

impl HttpBody for Stalled {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        Poll::Pending
    }
}

/// A body whose connection failed partway.
struct Broken;

impl HttpBody for Broken {
    type Data = Bytes;
    type Error = io::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, io::Error>>> {
        Poll::Ready(Some(Err(io::Error::from(io::ErrorKind::ConnectionReset))))
    }
}
