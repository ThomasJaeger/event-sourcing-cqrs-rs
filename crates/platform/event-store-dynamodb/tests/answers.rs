//! The adapter against answers DynamoDB gives and LocalStack cannot be made to: a stream over
//! several pages, a shard that ends, an iterator that runs out, an answer that is lost, and a
//! transaction cancelled for a reason of its own. A server in the test's process gives them.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use event_store_dynamodb::{
    DISPATCH_CHECKPOINT, DynamoDbConnection, DynamoDbDispatch, DynamoDbDispatchError,
    DynamoDbError, DynamoDbEventStore, DynamoDbSettings, dispatch_health, provision,
};
use kernel::{AppendError, EventStore, ReadError, error_chain};
use serde_json::{Value, json};

#[path = "dynamodb/feed.rs"]
#[allow(dead_code, reason = "the other test binary uses the rest")]
mod feed;
#[path = "dynamodb/given.rs"]
#[allow(dead_code, reason = "the other test binary uses the rest")]
mod given;

use feed::{Bus, Checkpoint, follow};
use given::{events, order};

/// Answers one request: the operation it names, what it holds, and how many came for that
/// operation before it.
type Script = dyn Fn(&str, &Value, usize) -> (u16, Value) + Send + Sync;

#[derive(Clone)]
struct Server {
    script: Arc<Script>,
    asked: Arc<Mutex<Vec<(String, Value)>>>,
}

impl Server {
    /// Serves a script on a port of its own, and connects to it.
    async fn answering(
        script: impl Fn(&str, &Value, usize) -> (u16, Value) + Send + Sync + 'static,
    ) -> (Self, DynamoDbConnection) {
        let server = Self {
            script: Arc::new(script),
            asked: Arc::default(),
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let app = Router::new().fallback(answer).with_state(server.clone());
        tokio::spawn(async move { axum::serve(listener, app).await });
        let settings = DynamoDbSettings::new(&url, Some("events")).unwrap();
        let connection = DynamoDbConnection::with_key(settings, "key", "hunter2").await;
        (server, connection)
    }

    /// What was asked of one operation, in order.
    fn asked(&self, operation: &str) -> Vec<Value> {
        let asked = self.asked.lock().unwrap();
        asked
            .iter()
            .filter(|(name, _)| name == operation)
            .map(|(_, request)| request.clone())
            .collect()
    }
}

async fn answer(
    State(server): State<Server>,
    headers: HeaderMap,
    body: Bytes,
) -> (StatusCode, [(&'static str, &'static str); 1], String) {
    let target = headers["x-amz-target"].to_str().unwrap();
    let operation = target.rsplit_once('.').unwrap().1.to_owned();
    let request: Value = serde_json::from_slice(&body).unwrap();
    let before = {
        let mut asked = server.asked.lock().unwrap();
        let before = asked.iter().filter(|(name, _)| *name == operation).count();
        asked.push((operation.clone(), request.clone()));
        before
    };
    let (status, answer) = (server.script)(&operation, &request, before);
    (
        StatusCode::from_u16(status).unwrap(),
        [("content-type", "application/x-amz-json-1.0")],
        answer.to_string(),
    )
}

fn error(code: &str, message: &str) -> (u16, Value) {
    let code = format!("com.amazonaws.dynamodb.v20120810#{code}");
    (400, json!({ "__type": code, "message": message }))
}

fn cancelled(codes: &[(&str, Option<&str>)]) -> (u16, Value) {
    let reasons: Vec<_> = codes
        .iter()
        .map(|(code, message)| json!({ "Code": code, "Message": message }))
        .collect();
    let (status, mut answer) = error("TransactionCanceledException", "Transaction cancelled");
    answer["CancellationReasons"] = json!(reasons);
    (status, answer)
}

fn counter_at(position: i64) -> (u16, Value) {
    (
        200,
        json!({ "Item": { "current": { "N": position.to_string() } } }),
    )
}

/// The DynamoDB error a refused append carries, and everything it says.
async fn refused_append(connection: &DynamoDbConnection) -> (DynamoDbError, String) {
    let store = DynamoDbEventStore::new(connection.clone());
    let stream = order();
    match store.append(&stream, 0, &events(&stream, 1, 1)).await {
        Err(AppendError::Storage(error)) => {
            let error = *error.downcast::<DynamoDbError>().unwrap();
            let said = format!("{error} {error:?}");
            (error, said)
        }
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn an_append_whose_answer_is_lost_is_sent_again_under_one_token() {
    let (server, connection) = Server::answering(|operation, _, before| match operation {
        "GetItem" => counter_at(0),
        // The first is stored, for all this client can tell, and the answer never came back.
        "TransactWriteItems" if before == 0 => (500, json!({})),
        _ => (200, json!({})),
    })
    .await;
    let store = DynamoDbEventStore::new(connection);
    let stream = order();

    store
        .append(&stream, 0, &events(&stream, 1, 1))
        .await
        .unwrap();

    let sent = server.asked("TransactWriteItems");
    assert_eq!(sent.len(), 2);
    assert!(sent[0]["ClientRequestToken"].is_string(), "{}", sent[0]);
    assert_eq!(sent[0], sent[1]);
}

#[tokio::test]
async fn an_append_that_loses_every_race_gives_up_in_the_end() {
    let (server, connection) = Server::answering(|operation, _, before| match operation {
        "GetItem" => counter_at(before as i64),
        _ => cancelled(&[
            ("ConditionalCheckFailed", None),
            ("None", None),
            ("None", None),
            ("None", None),
        ]),
    })
    .await;
    let started = Instant::now();

    let (error, said) = refused_append(&connection).await;

    // A random part of 50 milliseconds before nearly every attempt, six seconds in all.
    assert!(started.elapsed() > Duration::from_secs(4), "{said}");
    assert!(
        matches!(error, DynamoDbError::Contention { attempts: 256 }),
        "{said}"
    );
    // Each attempt draws from the counter as it then stands.
    let sent = server.asked("TransactWriteItems");
    assert_eq!(sent.len(), 256);
    let drawn = &sent[255]["TransactItems"][0]["Update"]["ExpressionAttributeValues"];
    assert_eq!(drawn[":current"]["N"], "255");
    assert_eq!(drawn[":next"]["N"], "256");
}

#[tokio::test]
async fn a_transaction_cancelled_for_another_reason_says_which() {
    let (server, connection) = Server::answering(|operation, _, _| match operation {
        "GetItem" => counter_at(0),
        _ => cancelled(&[
            ("None", None),
            (
                "ConditionalCheckFailed",
                Some("The conditional request failed"),
            ),
            (
                "ThrottlingError",
                Some("Throughput exceeds the current capacity"),
            ),
            ("None", None),
        ]),
    })
    .await;

    let (error, said) = refused_append(&connection).await;

    assert!(matches!(error, DynamoDbError::Refused { .. }), "{said}");
    assert_eq!(
        error.to_string(),
        "DynamoDB refused to append events: ThrottlingError: Throughput exceeds the current capacity"
    );
    assert_eq!(server.asked("TransactWriteItems").len(), 1);
}

#[tokio::test]
async fn a_failure_never_repeats_the_answer_or_the_key() {
    let (_, connection) = Server::answering(|_, _, _| {
        let (_, mut answer) = error("AccessDeniedException", "not authorized");
        answer["trace"] = json!("internal detail");
        (400, answer)
    })
    .await;
    let (_, said) = refused_append(&connection).await;
    assert!(
        said.contains("AccessDeniedException: not authorized"),
        "{said}"
    );
    assert!(!said.contains("internal detail"), "{said}");
    assert!(!said.contains("hunter2"), "{said}");
    assert!(!format!("{connection:?}").contains("hunter2"));

    // And one that is no answer of DynamoDB's at all, such as a proxy's.
    let (_, connection) = Server::answering(|_, _, _| (403, json!("internal detail"))).await;
    let (_, said) = refused_append(&connection).await;
    assert!(said.contains("an unnamed error"), "{said}");
    assert!(!said.contains("internal detail"), "{said}");

    // Nor an answer that says it is one and does not read.
    let (_, connection) = Server::answering(|_, _, _| (200, json!("internal detail"))).await;
    let (error, said) = refused_append(&connection).await;
    assert!(matches!(error, DynamoDbError::Unanswered { .. }), "{said}");
    assert!(!said.contains("internal detail"), "{said}");
}

#[tokio::test]
async fn a_service_that_is_not_there_is_named_as_such_at_once() {
    // Taken and let go, so nothing listens there.
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let url = format!("http://127.0.0.1:{port}");
    let settings = DynamoDbSettings::new(&url, None).unwrap();
    let connection = DynamoDbConnection::with_key(settings, "key", "hunter2").await;
    let started = Instant::now();

    let read = DynamoDbEventStore::new(connection).read_all(0, 10).await;

    let said = error_chain(&read.unwrap_err());
    assert!(
        said.contains("did not answer") && said.contains("refused"),
        "{said}"
    );
    assert!(started.elapsed() < Duration::from_secs(5), "{said}");
}

/// How long a read of a service at this address went on before it said the service did not answer.
async fn unanswered_after(address: std::net::SocketAddr) -> Duration {
    let settings = DynamoDbSettings::new(&format!("http://{address}"), None).unwrap();
    let connection = DynamoDbConnection::with_key(settings, "key", "hunter2").await;
    let started = tokio::time::Instant::now();
    let read = tokio::time::timeout(
        Duration::from_secs(120),
        DynamoDbEventStore::new(connection).read_all(0, 10),
    )
    .await
    .expect("the read should end by itself");
    let said = error_chain(&read.unwrap_err());
    assert!(said.contains("did not answer"), "{said}");
    started.elapsed()
}

#[tokio::test(start_paused = true)]
async fn a_service_that_takes_a_request_and_never_answers_is_given_ten_seconds_four_times() {
    // The system accepts for it, and nobody reads.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();

    let waited = unanswered_after(listener.local_addr().unwrap()).await;

    assert!((40..46).contains(&waited.as_secs()), "{waited:?}");
}

#[tokio::test(start_paused = true)]
async fn a_service_that_does_not_take_a_connection_is_given_five_seconds_four_times() {
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let listener = socket.listen(1).unwrap();
    let address = listener.local_addr().unwrap();
    // Nobody accepts, so once its queue is full the system leaves a new connection waiting.
    let mut queued = Vec::new();
    while let Ok(taken) = std::net::TcpStream::connect_timeout(&address, Duration::from_millis(200))
    {
        queued.push(taken);
    }

    let waited = unanswered_after(address).await;

    assert!((20..26).contains(&waited.as_secs()), "{waited:?}");
}

#[tokio::test(start_paused = true)]
async fn a_table_that_never_becomes_active_is_given_up_after_fifteen_seconds() {
    let (server, connection) = Server::answering(|operation, _, _| match operation {
        "DescribeTable" => (200, json!({ "Table": { "TableStatus": "CREATING" } })),
        // Another host is making it.
        _ => error("ResourceInUseException", "Table already exists"),
    })
    .await;
    let started = tokio::time::Instant::now();

    let error = provision(&connection).await.unwrap_err();

    assert_eq!(error.to_string(), "table 'events' did not become ACTIVE");
    assert!(started.elapsed() >= Duration::from_millis(14_750));
    assert_eq!(server.asked("CreateTable").len(), 1);
    assert!(server.asked("PutItem").is_empty());
}

// DynamoDB would refuse the transaction as a whole and not say why. LocalStack names the id's row,
// so only the request that is never sent tells the two apart.
#[tokio::test]
async fn a_batch_that_repeats_an_event_id_is_refused_before_it_is_sent() {
    let (server, connection) = Server::answering(|_, _, _| counter_at(0)).await;
    let stream = order();
    let mut batch = events(&stream, 1, 2);
    batch[1].event_id = batch[0].event_id;
    batch[1].metadata.event_id = batch[0].event_id;

    let refused = DynamoDbEventStore::new(connection)
        .append(&stream, 0, &batch)
        .await;

    assert!(
        matches!(refused, Err(AppendError::DuplicateEventId { .. })),
        "{refused:?}"
    );
    assert!(server.asked("TransactWriteItems").is_empty());
}

// DynamoDB answers an eventually consistent read unless it is asked not to, and such a read may miss
// an event already stored. LocalStack's reads always see every write.
#[tokio::test]
async fn every_read_is_strongly_consistent() {
    let (server, connection) = Server::answering(|operation, _, _| match operation {
        "GetItem" => counter_at(1),
        _ => (200, json!({ "Items": [] })),
    })
    .await;
    let store = DynamoDbEventStore::new(connection.clone());
    let stream = order();

    store
        .append(&stream, 1, &events(&stream, 2, 2))
        .await
        .unwrap();
    store.read_stream(&stream, 0).await.unwrap();
    store.read_stream_window(&stream, 5).await.unwrap();
    store
        .read_process_manager_stream(&given::workflow(), 0)
        .await
        .unwrap();
    store.read_all(0, 10).await.unwrap();
    dispatch_health(&connection, 0, None).await.unwrap();

    let reads = [server.asked("GetItem"), server.asked("Query")].concat();
    // The stream's head and the counter for the append, the four reads, and the counter and the log
    // for the health.
    assert_eq!(reads.len(), 8);
    for read in reads {
        assert_eq!(read["ConsistentRead"], true, "{read}");
    }
}

/// A log of `count` events, as `read_all` asks for it.
fn log_of(count: i64, request: &Value) -> (u16, Value) {
    let after: i64 = request["ExpressionAttributeValues"][":after"]["N"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    let id = "00000000-0000-0000-0000-000000000001";
    let rows: Vec<_> = (after.max(0) + 1..=count)
        .map(|position| {
            json!({
                "sk": { "N": position.to_string() },
                "stream_id": { "S": order().as_str() },
                "version": { "N": "1" },
                "event_id": { "S": id },
                "event_type": { "S": "OrderNoted" },
                "event_version": { "N": "1" },
                "payload": { "S": "{}" },
                "metadata": { "S": json!({
                    "event_id": id, "correlation_id": id, "causation_id": id, "actor_id": id,
                    "source": "Test", "occurred_utc": "2026-03-14T09:30:05Z", "tenant_id": id,
                    "idempotency_key": null,
                }).to_string() },
                "occurred_utc": { "S": "2026-03-14T09:30:05.0000000Z" },
                "position": { "N": position.to_string() },
            })
        })
        .collect();
    (200, json!({ "Items": rows, "Count": rows.len() }))
}

fn quiet(next: Option<&str>) -> (u16, Value) {
    (200, json!({ "Records": [], "NextShardIterator": next }))
}

fn woken(next: Option<&str>) -> (u16, Value) {
    (
        200,
        json!({ "Records": [{ "eventID": "1", "eventName": "INSERT" }], "NextShardIterator": next }),
    )
}

fn iterator_for(request: &Value) -> (u16, Value) {
    assert_eq!(request["ShardIteratorType"], "LATEST");
    let shard = request["ShardId"].as_str().unwrap();
    (200, json!({ "ShardIterator": format!("{shard}:0") }))
}

#[tokio::test]
async fn the_enabled_stream_and_its_shards_are_found_on_later_pages() {
    let (server, connection) = Server::answering(|operation, request, before| match operation {
        "ListStreams" => match request["ExclusiveStartStreamArn"].as_str() {
            None => (
                200,
                json!({ "Streams": [{ "StreamArn": "old" }], "LastEvaluatedStreamArn": "old" }),
            ),
            Some("old") => (200, json!({ "Streams": [{ "StreamArn": "live" }] })),
            other => panic!("{other:?}"),
        },
        "DescribeStream" => {
            let live = request["StreamArn"] == "live";
            let status = if live { "ENABLED" } else { "DISABLED" };
            let (shards, last) = match request["ExclusiveStartShardId"].as_str() {
                None => (json!([{ "ShardId": "a" }]), json!("a")),
                Some("a") => (json!([{ "ShardId": "b" }]), Value::Null),
                other => panic!("{other:?}"),
            };
            (
                200,
                json!({ "StreamDescription": {
                    "StreamStatus": status, "Shards": shards, "LastEvaluatedShardId": last,
                } }),
            )
        }
        "GetShardIterator" => {
            assert_eq!(request["StreamArn"], "live");
            iterator_for(request)
        }
        // The shard on the second page is the one that wakes the dispatch, once.
        "GetRecords" if request["ShardIterator"] == "b:0" => woken(Some("b:1")),
        "GetRecords" => quiet(request["ShardIterator"].as_str()),
        "Query" => log_of(if before == 0 { 0 } else { 2 }, request),
        other => panic!("{other}"),
    })
    .await;
    let (checkpoint, bus) = (Checkpoint::default(), Bus::default());

    let ended = follow(&connection, &checkpoint, &bus, || {
        checkpoint.delivered_positions().len() == 2
    })
    .await;

    assert!(ended.is_none(), "{ended:?}");
    assert_eq!(bus.positions(), [1, 2]);
    assert_eq!(server.asked("GetShardIterator").len(), 2);
}

/// The answers of a stream with one shard at a time, whose first shard is over by the second read.
fn stream_with(shards: &[&str]) -> (u16, Value) {
    let shards: Vec<_> = shards.iter().map(|id| json!({ "ShardId": id })).collect();
    (
        200,
        json!({ "StreamDescription": { "StreamStatus": "ENABLED", "Shards": shards } }),
    )
}

// What was stored between the first shard's end and the second's start wakes no one, so finding a
// shard reads the log.
#[tokio::test]
async fn a_shard_that_ends_is_followed_by_its_successor_and_the_log_is_read() {
    let (server, connection) = Server::answering(|operation, request, before| match operation {
        "ListStreams" => (200, json!({ "Streams": [{ "StreamArn": "live" }] })),
        // Once to find the stream, once to list its shards, and from then on with the successor.
        "DescribeStream" if before < 2 => stream_with(&["a"]),
        "DescribeStream" => stream_with(&["a", "b"]),
        "GetShardIterator" => iterator_for(request),
        "GetRecords" if request["ShardIterator"] == "a:0" => quiet(None),
        "GetRecords" => quiet(request["ShardIterator"].as_str()),
        "Query" => log_of(if before == 0 { 0 } else { 1 }, request),
        other => panic!("{other}"),
    })
    .await;
    let (checkpoint, bus) = (Checkpoint::default(), Bus::default());

    let ended = follow(&connection, &checkpoint, &bus, || {
        checkpoint.delivered_positions().len() == 1
    })
    .await;

    assert!(ended.is_none(), "{ended:?}");
    // Each shard is started once, and the one that ended is not read again.
    let started: Vec<_> = server
        .asked("GetShardIterator")
        .iter()
        .map(|request| request["ShardId"].clone())
        .collect();
    assert_eq!(started, ["a", "b"]);
    let ends = server.asked("GetRecords");
    let of_a = ends.iter().filter(|read| read["ShardIterator"] == "a:0");
    assert_eq!(of_a.count(), 1);
    // The list is read when a shard ends, and not with every pass.
    assert_eq!(server.asked("DescribeStream").len(), 3);
}

#[tokio::test]
async fn an_iterator_that_ran_out_is_replaced_and_the_log_is_read() {
    let (server, connection) = Server::answering(|operation, request, before| match operation {
        "ListStreams" => (200, json!({ "Streams": [{ "StreamArn": "live" }] })),
        "DescribeStream" => stream_with(&["a"]),
        "GetShardIterator" => (200, json!({ "ShardIterator": format!("a:{before}") })),
        "GetRecords" if request["ShardIterator"] == "a:0" => {
            error("ExpiredIteratorException", "Iterator expired")
        }
        "GetRecords" => quiet(request["ShardIterator"].as_str()),
        "Query" => log_of(if before == 0 { 0 } else { 1 }, request),
        other => panic!("{other}"),
    })
    .await;
    let (checkpoint, bus) = (Checkpoint::default(), Bus::default());

    let ended = follow(&connection, &checkpoint, &bus, || {
        checkpoint.delivered_positions().len() == 1
    })
    .await;

    assert!(ended.is_none(), "{ended:?}");
    assert_eq!(server.asked("GetShardIterator").len(), 2);
}

#[tokio::test]
async fn a_stream_that_cannot_be_read_ends_the_dispatch_once_the_log_is_delivered() {
    // Not found at all, without a shard, and refused while it is read.
    for fault in ["ListStreams", "Shards", "GetRecords"] {
        let (_, connection) = Server::answering(move |operation, request, _| match operation {
            _ if operation == fault => error("AccessDeniedException", "not authorized"),
            "ListStreams" => (200, json!({ "Streams": [{ "StreamArn": "live" }] })),
            "DescribeStream" if fault == "Shards" => stream_with(&[]),
            "DescribeStream" => stream_with(&["a"]),
            "GetShardIterator" => iterator_for(request),
            "Query" => log_of(2, request),
            other => panic!("{other}"),
        })
        .await;
        let (checkpoint, bus) = (Checkpoint::default(), Bus::default());

        let ended = follow(&connection, &checkpoint, &bus, || false).await;

        match (fault, ended) {
            ("Shards", Some(DynamoDbDispatchError::Stream(DynamoDbError::NoShards { .. }))) => {}
            ("Shards", ended) => panic!("{ended:?}"),
            (_, Some(DynamoDbDispatchError::Stream(DynamoDbError::Refused { code, .. }))) => {
                assert_eq!(code, "AccessDeniedException");
            }
            (_, ended) => panic!("{fault}: {ended:?}"),
        }
        assert_eq!(bus.positions(), [1, 2], "{fault}");
    }
}

// A quiet stream costs a request every quarter of a second and no read of the table.
#[tokio::test(start_paused = true)]
async fn a_quiet_stream_is_asked_four_times_a_second_and_the_table_is_left_alone() {
    let (server, connection) = Server::answering(|operation, request, _| match operation {
        "ListStreams" => (200, json!({ "Streams": [{ "StreamArn": "live" }] })),
        "DescribeStream" => stream_with(&["a"]),
        "GetShardIterator" => iterator_for(request),
        "GetRecords" => quiet(request["ShardIterator"].as_str()),
        "Query" => log_of(0, request),
        other => panic!("{other}"),
    })
    .await;

    run_for(Duration::from_secs(10), &connection, &Bus::default()).await;

    assert_eq!(server.asked("Query").len(), 1);
    let asked = server.asked("GetRecords").len();
    assert!((38..=41).contains(&asked), "{asked}");
}

/// Runs a dispatch for so long on the test's own clock.
async fn run_for(time: Duration, connection: &DynamoDbConnection, bus: &Bus) {
    let dispatch = DynamoDbDispatch::new(connection.clone(), Checkpoint::default());
    let ran = tokio::time::timeout(time, dispatch.run(bus)).await;
    assert!(ran.is_err(), "the dispatch ended: {ran:?}");
}

// A shard that splits stays open for a while beside the ones it split into, so its end is not what
// tells of them.
#[tokio::test(start_paused = true)]
async fn a_shard_no_other_shards_end_tells_of_is_found_within_thirty_seconds() {
    let (server, connection) = Server::answering(|operation, request, before| match operation {
        "ListStreams" => (200, json!({ "Streams": [{ "StreamArn": "live" }] })),
        "DescribeStream" if before < 2 => stream_with(&["a"]),
        "DescribeStream" => stream_with(&["a", "b"]),
        "GetShardIterator" => iterator_for(request),
        "GetRecords" => quiet(request["ShardIterator"].as_str()),
        "Query" => log_of(if before == 0 { 0 } else { 1 }, request),
        other => panic!("{other}"),
    })
    .await;

    let bus = Bus::default();
    run_for(Duration::from_secs(29), &connection, &bus).await;
    assert!(bus.positions().is_empty(), "{:?}", bus.positions());
    assert_eq!(server.asked("DescribeStream").len(), 2);

    // The same again, for long enough.
    server.asked.lock().unwrap().clear();
    let bus = Bus::default();
    run_for(Duration::from_secs(32), &connection, &bus).await;
    assert_eq!(bus.positions(), [1]);
    assert_eq!(server.asked("GetShardIterator").len(), 2);
}

#[tokio::test]
async fn a_record_on_any_shard_wakes_the_dispatch() {
    for waking in ["a", "b"] {
        let (_, connection) =
            Server::answering(move |operation, request, before| match operation {
                "ListStreams" => (200, json!({ "Streams": [{ "StreamArn": "live" }] })),
                "DescribeStream" => stream_with(&["a", "b"]),
                "GetShardIterator" => iterator_for(request),
                "GetRecords" if request["ShardIterator"] == format!("{waking}:0") => {
                    woken(Some("woken"))
                }
                "GetRecords" => quiet(request["ShardIterator"].as_str()),
                "Query" => log_of(if before == 0 { 0 } else { 1 }, request),
                other => panic!("{other}"),
            })
            .await;
        let (checkpoint, bus) = (Checkpoint::default(), Bus::default());

        let ended = follow(&connection, &checkpoint, &bus, || {
            checkpoint.delivered_positions().len() == 1
        })
        .await;

        assert!(ended.is_none(), "{waking}: {ended:?}");
    }
}

#[tokio::test]
async fn workflow_events_past_the_last_aggregates_are_not_read_to_say_nothing_waits() {
    let (server, connection) = Server::answering(|_, _, _| {
        let counter = json!({ "current": { "N": "1000" }, "last_aggregate": { "N": "5" } });
        (200, json!({ "Item": counter }))
    })
    .await;

    let health = dispatch_health(&connection, 5, None).await.unwrap();

    assert!(health.pending_position.is_none() && !health.incomplete);
    assert!(server.asked("Query").is_empty());
}

#[test]
fn the_checkpoint_is_the_row_csharp_keeps() {
    assert_eq!(DISPATCH_CHECKPOINT, "dynamodb-stream-dispatch");
}

#[tokio::test]
async fn a_window_over_several_answers_asks_each_only_for_what_is_missing() {
    let (server, connection) = Server::answering(|_, request, before| {
        let (status, mut answer) = log_of(if before == 0 { 2 } else { 9 }, request);
        if before == 0 {
            answer["LastEvaluatedKey"] = json!({ "pk": { "S": "order" }, "sk": { "N": "2" } });
        }
        (status, answer)
    })
    .await;

    let window = DynamoDbEventStore::new(connection)
        .read_stream_window(&order(), 4)
        .await
        .unwrap();

    assert!(window.events.len() == 4 && window.has_more, "{window:?}");
    let limits: Vec<_> = server
        .asked("Query")
        .iter()
        .map(|query| query["Limit"].clone())
        .collect();
    // Four and the one that says there are more, then the three the first answer left out.
    assert_eq!(limits, [5, 3]);
}

// Only a stream's own first event has to be version 1. A read that starts later and expects it
// would reread sixty-four times and then answer the same.
#[tokio::test]
async fn a_read_from_the_middle_of_a_stream_asks_once() {
    let (server, connection) = Server::answering(|_, request, _| log_of(5, request)).await;

    let events = DynamoDbEventStore::new(connection)
        .read_stream(&order(), 3)
        .await
        .unwrap();

    assert_eq!(events.len(), 2);
    assert_eq!(server.asked("Query").len(), 1);
}

// Writers at work leave a read a new gap at every turn. Each one it gets past is no sign that the
// next will stay.
#[tokio::test]
async fn a_log_that_keeps_moving_is_read_past_any_number_of_gaps() {
    let (server, connection) = Server::answering(|_, request, before| {
        let (status, mut answer) = log_of(100, request);
        if before < 98 {
            let rows = answer["Items"].as_array_mut().unwrap();
            rows.drain(1..rows.len() - 1);
        }
        (status, answer)
    })
    .await;

    let events = DynamoDbEventStore::new(connection)
        .read_all(0, 100)
        .await
        .unwrap();

    assert_eq!(events.len(), 100);
    assert_eq!(server.asked("Query").len(), 99);
}

#[tokio::test]
async fn a_read_the_service_refuses_never_passes_for_an_empty_log() {
    let (_, connection) =
        Server::answering(|_, _, _| error("AccessDeniedException", "not authorized")).await;
    let store = DynamoDbEventStore::new(connection);
    let stream = order();

    for read in [
        store.read_all(0, 10).await,
        store.read_stream(&stream, 0).await,
    ] {
        assert!(matches!(read, Err(ReadError::Storage(_))), "{read:?}");
    }
}
