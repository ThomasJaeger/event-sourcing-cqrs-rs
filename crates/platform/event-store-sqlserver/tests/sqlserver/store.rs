//! The event store beyond the shared contract: the rows it writes, the rows C# writes, and the
//! append lock.

use std::time::Duration;

use event_store_sqlserver::{APPEND_LOCK_RESOURCE, SqlServerEventStore, SqlServerPool};
use kernel::{
    Aggregate, AppendError, DecisionContext, EventCodec, EventMetadata, EventStore, ReadError,
    StreamId, TenantId, Timestamp,
};
use sales::{Order, OrderCommand, OrderEvent, ShipOrder};
use serde_json::{Value, json};
use uuid::Uuid;

use super::{
    Server, count, event, holding, instant, json_rows, metadata_for, order_stream, read_fixture,
    run, run_with, until_waiting, workflow_stream,
};

const EVENT_ROWS: &str = "SELECT * FROM event_store.events ORDER BY global_position";
const OUTBOX_COUNT: &str = "SELECT COUNT(*) FROM event_store.outbox";
const EVENT_COUNT: &str = "SELECT COUNT(*) FROM event_store.events";

pub(super) async fn an_event_is_the_rows_csharp_writes(server: Server) {
    let (pool, store) = server.fresh_pool_and_store().await;
    let tenant = TenantId::new(Uuid::new_v4()).unwrap();
    let stream = StreamId::new(Order::STREAM_PREFIX, tenant, Uuid::new_v4());
    let mut written = event(&stream, 1, r#"{"note": "Zürich <b> 🚚", "amount": 12.50}"#);
    written.metadata.source = "Wörker".to_owned();
    written.event_version = 2;

    store
        .append(&stream, 0, std::slice::from_ref(&written))
        .await
        .unwrap();

    // The text System.Text.Json writes for the same values: compact, and ASCII by escaping.
    let payload = r#"{"note":"Z\u00FCrich \u003Cb\u003E \uD83D\uDE9A","amount":12.50}"#;
    let metadata = format!(
        concat!(
            r#"{{"event_id":"{}","correlation_id":"{}","causation_id":"{}","actor_id":"{}","#,
            r#""source":"W\u00F6rker","occurred_utc":"2026-03-16T08:15:42.987654Z","#,
            r#""tenant_id":"{}","idempotency_key":null}}"#
        ),
        written.event_id,
        written.metadata.correlation_id,
        written.metadata.causation_id,
        written.metadata.actor_id,
        tenant.as_uuid(),
    );
    assert_eq!(
        json_rows(&pool, EVENT_ROWS).await,
        [json!({
            "global_position": 1,
            "stream_id": stream.as_str(),
            "stream_version": 1,
            "event_id": written.event_id,
            "event_type": "OrderNoted",
            "event_version": 2,
            "payload": payload,
            "metadata": metadata,
            "occurred_utc": "2026-03-16T08:15:42.987654Z",
            "correlation_id": written.metadata.correlation_id,
            "causation_id": written.metadata.causation_id,
            "tenant_id": tenant.as_uuid(),
        })]
    );
    let outbox = json_rows(&pool, "SELECT * FROM event_store.outbox").await;
    assert_eq!(outbox.len(), 1);
    let mut outbox = outbox[0].clone();
    // The database stamps this one.
    assert!(outbox["enqueued_utc"].is_string());
    outbox.as_object_mut().unwrap().remove("enqueued_utc");
    assert_eq!(
        outbox,
        json!({
            "outbox_id": 1,
            "event_id": written.event_id,
            "event_type": "OrderNoted",
            "event_version": 2,
            "payload": payload,
            "metadata": metadata,
            "destination": null,
            "occurred_utc": "2026-03-16T08:15:42.987654Z",
            "sent_utc": null,
            "attempt_count": 0,
            "next_attempt_at": null,
            "last_error": null,
            "global_position": 1,
            "correlation_id": written.metadata.correlation_id,
        })
    );
}

// A C# fixture read and appended again is stored as the bytes C# wrote.
pub(super) async fn csharps_own_text_is_stored_byte_for_byte(server: Server) {
    let (pool, store) = server.fresh_pool_and_store().await;
    let payload = read_fixture("OrderLineAdded.v1.json");
    let metadata = read_fixture("EventMetadata.full.json");
    let recorded: EventMetadata = serde_json::from_str(&metadata).unwrap();
    let stream = StreamId::new(Order::STREAM_PREFIX, recorded.tenant, Uuid::new_v4());
    let mut written = event(&stream, 1, "{}");
    written.event_id = recorded.event_id;
    written.event_type = "OrderLineAdded".to_owned();
    written.payload = OrderEvent::decode("OrderLineAdded", 1, &payload)
        .unwrap()
        .encode()
        .unwrap();
    written.metadata = recorded;

    store.append(&stream, 0, &[written]).await.unwrap();

    let rows = json_rows(&pool, EVENT_ROWS).await;
    assert_eq!(rows[0]["payload"], payload);
    assert_eq!(rows[0]["metadata"], metadata);
}

// Rows as the C# store writes them: payloads straight from the C# fixtures, escaping included.
// The Rust adapter reads them, the Sales codec upcasts the version-1 draft, and the rebuilt order
// decides its next command exactly as the C# order would.
pub(super) async fn an_order_written_in_the_csharp_wire_format_replays_and_decides(server: Server) {
    let (pool, store) = server.fresh_pool_and_store().await;
    let order_id: Uuid = "6f2b1c1e-4b8a-4d6e-9a51-0c3f7d2e8a10".parse().unwrap();
    let stream = StreamId::new(Order::STREAM_PREFIX, TenantId::DEFAULT, order_id);
    let rows = [
        ("OrderDrafted", 1_i16, "OrderDrafted.v1.json"),
        ("OrderLineAdded", 1, "OrderLineAdded.v1.json"),
        ("ShippingAddressSet", 1, "ShippingAddressSet.v1.json"),
        ("OrderPlaced", 1, "OrderPlaced.v1.json"),
    ];
    for (version, (event_type, event_version, fixture)) in (1_i32..).zip(rows) {
        let event_id = Uuid::new_v4();
        let mut metadata: Value =
            serde_json::from_str(&read_fixture("EventMetadata.minimal.json")).unwrap();
        metadata["event_id"] = Value::String(event_id.to_string());
        let payload = read_fixture(fixture);
        insert(
            &pool,
            &stream,
            version,
            (event_type, event_version),
            &payload,
            &metadata.to_string(),
        )
        .await;
    }

    let mut order = Order::default();
    for stored in store.read_stream(&stream, 0).await.unwrap() {
        let event =
            OrderEvent::decode(&stored.event_type, stored.event_version, &stored.payload).unwrap();
        if let OrderEvent::OrderDrafted(drafted) = &event {
            assert_eq!(
                drafted.channel, "unknown",
                "the version-1 draft is upcast on read"
            );
        }
        if let OrderEvent::OrderLineAdded(added) = &event {
            assert_eq!(
                added.sku, "SKU-Ä&+<1>",
                "C#'s \\u escapes read back as the original text"
            );
        }
        order.evolve(&event).unwrap();
    }

    let context = DecisionContext {
        now: instant(),
        source: "Api".to_owned(),
    };
    let ship = OrderCommand::ShipOrder(ShipOrder {
        order_id,
        carrier: "UPS".to_owned(),
        tracking_number: "1Z999AA10123456784".to_owned(),
    });
    let decided = order.decide(&ship, &context).unwrap();
    assert!(
        matches!(decided.as_slice(), [OrderEvent::OrderShipped(_)]),
        "{decided:?}"
    );
}

pub(super) async fn every_appended_event_reaches_the_outbox_in_the_same_transaction(
    server: Server,
) {
    let (pool, store) = server.fresh_pool_and_store().await;
    let stream = order_stream();
    let events = [
        event(&stream, 1, r#"{"n":1}"#),
        event(&stream, 2, r#"{"n":2}"#),
    ];
    store.append(&stream, 0, &events).await.unwrap();

    let columns = "event_id, event_type, event_version, payload, metadata, occurred_utc, \
                   global_position, correlation_id";
    let logged = json_rows(
        &pool,
        format!("SELECT {columns} FROM event_store.events ORDER BY global_position"),
    )
    .await;
    assert_eq!(logged.len(), 2);
    assert_eq!(
        json_rows(
            &pool,
            format!("SELECT {columns} FROM event_store.outbox ORDER BY outbox_id"),
        )
        .await,
        logged
    );

    // A refused append leaves no outbox row behind, whether the head refuses it or a row does.
    let late = [event(&stream, 2, r#"{"n":3}"#)];
    assert!(matches!(
        store.append(&stream, 1, &late).await,
        Err(AppendError::Concurrency { .. })
    ));
    let mut repeating = [event(&stream, 3, "{}"), event(&stream, 4, "{}")];
    repeating[1].event_id = events[0].event_id;
    repeating[1].metadata.event_id = events[0].event_id;
    assert!(matches!(
        store.append(&stream, 2, &repeating).await,
        Err(AppendError::DuplicateEventId { .. })
    ));
    assert_eq!(count(&pool, OUTBOX_COUNT).await, 2);
    assert_eq!(count(&pool, EVENT_COUNT).await, 2);
}

// The contract covers rows the Rust path writes. This row goes in as the C# process-manager path
// writes it, so a workflow stream C# wrote stays out of read_all too.
pub(super) async fn read_all_never_returns_process_manager_streams(server: Server) {
    let (pool, store) = server.fresh_pool_and_store().await;
    let metadata = serde_json::to_string(&metadata_for(Uuid::new_v4(), TenantId::DEFAULT)).unwrap();
    insert(
        &pool,
        &workflow_stream(),
        1,
        ("FulfillmentStarted", 1),
        "{}",
        &metadata,
    )
    .await;
    let stream = order_stream();
    let aggregate_event = event(&stream, 1, "{}");
    store
        .append(&stream, 0, std::slice::from_ref(&aggregate_event))
        .await
        .unwrap();

    let all = store.read_all(0, 100).await.unwrap();

    assert_eq!(
        all.iter().map(|event| event.event_id).collect::<Vec<_>>(),
        [aggregate_event.event_id]
    );
}

// A workflow's own events are coordination state, so they share the log but never the outbox.
pub(super) async fn a_process_manager_append_writes_no_outbox_row(server: Server) {
    let (pool, store) = server.fresh_pool_and_store().await;
    let workflow = workflow_stream();
    let events = [
        event(&workflow, 1, r#"{"n":1}"#),
        event(&workflow, 2, r#"{"n":2}"#),
    ];

    store
        .append_process_manager_events(&workflow, 0, &events)
        .await
        .unwrap();

    assert_eq!(count(&pool, EVENT_COUNT).await, 2);
    assert_eq!(count(&pool, OUTBOX_COUNT).await, 0);
}

pub(super) async fn a_rolled_back_append_leaves_a_gap_that_readers_pass(server: Server) {
    let store = server.fresh_store().await;
    let first_stream = order_stream();
    let first = event(&first_stream, 1, "{}");
    store
        .append(&first_stream, 0, std::slice::from_ref(&first))
        .await
        .unwrap();

    // The duplicate id fails on the insert, after the identity has handed out a position.
    let second_stream = order_stream();
    let mut duplicate = event(&second_stream, 1, "{}");
    duplicate.event_id = first.event_id;
    duplicate.metadata.event_id = first.event_id;
    let result = store.append(&second_stream, 0, &[duplicate]).await;
    assert!(
        matches!(result, Err(AppendError::DuplicateEventId { .. })),
        "{result:?}"
    );

    let after = event(&second_stream, 1, "{}");
    store
        .append(&second_stream, 0, std::slice::from_ref(&after))
        .await
        .unwrap();
    let all = store.read_all(0, 100).await.unwrap();
    assert_eq!(all.len(), 2);
    assert!(
        all[1].global_position > all[0].global_position + 1,
        "the burned position is a gap"
    );
    assert_eq!(
        store.read_all(all[0].global_position, 100).await.unwrap()[0].event_id,
        after.event_id
    );
}

pub(super) async fn concurrent_appends_to_one_stream_let_exactly_one_win(server: Server) {
    let store = server.fresh_store().await;
    let stream = order_stream();
    let mut writers = Vec::new();
    for _ in 0..8 {
        let store = store.clone();
        let stream = stream.clone();
        writers.push(tokio::spawn(async move {
            let events = [event(&stream, 1, "{}"), event(&stream, 2, "{}")];
            store.append(&stream, 0, &events).await
        }));
    }
    let mut won = 0;
    for writer in writers {
        match writer.await.unwrap() {
            Ok(()) => won += 1,
            Err(AppendError::Concurrency {
                expected_version: 0,
                ..
            }) => {}
            Err(other) => panic!("a losing writer must see a concurrency conflict, got {other:?}"),
        }
    }
    assert_eq!(won, 1);
    assert_eq!(store.read_stream(&stream, 0).await.unwrap().len(), 2);
}

// ---------------------------------------------------------------------------------------------
// The append lock

// The other writer holds the lock, writes version 1 and commits. An append that expected an
// empty stream must see that version, so its head is read after the lock is granted.
pub(super) async fn an_append_waits_for_the_append_lock_and_reads_the_head_after_it(
    server: Server,
) {
    let (pool, store) = server.fresh_pool_and_store().await;
    let stream = order_stream();
    let mut other_host = holding(&pool, APPEND_LOCK_RESOURCE).await;
    let waiting = {
        let (store, stream) = (store.clone(), stream.clone());
        tokio::spawn(async move { store.append(&stream, 0, &[event(&stream, 1, "{}")]).await })
    };
    let to_a_workflow = {
        let store = store.clone();
        let workflow = workflow_stream();
        tokio::spawn(async move {
            store
                .append_process_manager_events(&workflow, 0, &[event(&workflow, 1, "{}")])
                .await
        })
    };
    until_waiting(&pool, 2).await;
    assert!(!waiting.is_finished() && !to_a_workflow.is_finished());

    let metadata = serde_json::to_string(&metadata_for(Uuid::new_v4(), TenantId::DEFAULT)).unwrap();
    let client = other_host.client();
    client
        .execute(
            INSERT_EVENT,
            &[
                &stream.as_str(),
                &1_i32,
                &Uuid::new_v4(),
                &"OrderNoted",
                &1_i16,
                &"{}",
                &metadata.as_str(),
            ],
        )
        .await
        .unwrap();
    client.commit_transaction().await.unwrap();

    let result = waiting.await.unwrap();
    assert!(
        matches!(result, Err(AppendError::Concurrency { .. })),
        "{result:?}"
    );
    to_a_workflow.await.unwrap().unwrap();
    assert_eq!(store.read_stream(&stream, 0).await.unwrap().len(), 1);
}

// The lock makes the head check authoritative for every writer that takes it. One that does not,
// such as an operator's script, can still take a version between the check and the insert, and only
// the version constraint is left to say so.
pub(super) async fn a_version_a_writer_without_the_lock_took_is_a_concurrency_conflict(
    server: Server,
) {
    let (pool, store) = server.fresh_pool_and_store().await;
    let stream = order_stream();
    let metadata = serde_json::to_string(&metadata_for(Uuid::new_v4(), TenantId::DEFAULT)).unwrap();
    let mut script = pool.acquire().await.unwrap();
    script.client().begin_transaction().await.unwrap();
    script
        .client()
        .execute(
            INSERT_EVENT,
            &[
                &stream.as_str(),
                &1_i32,
                &Uuid::new_v4(),
                &"OrderNoted",
                &1_i16,
                &"{}",
                &metadata.as_str(),
            ],
        )
        .await
        .unwrap();

    // The append reads an empty stream, because the row is not committed, and waits on its key.
    let appending = {
        let (store, stream) = (store.clone(), stream.clone());
        tokio::spawn(async move { store.append(&stream, 0, &[event(&stream, 1, "{}")]).await })
    };
    until_waiting(&pool, 1).await;
    script.client().commit_transaction().await.unwrap();

    let result = appending.await.unwrap();
    assert!(
        matches!(
            result,
            Err(AppendError::Concurrency {
                expected_version: 0,
                ..
            })
        ),
        "{result:?}"
    );
    assert_eq!(count(&pool, EVENT_COUNT).await, 1);
    assert_eq!(count(&pool, OUTBOX_COUNT).await, 0);
}

pub(super) async fn a_reader_never_waits_for_an_append(server: Server) {
    let (pool, store) = server.fresh_pool_and_store().await;
    let stream = order_stream();
    let mut writer = pool.acquire().await.unwrap();
    let client = writer.client();
    client.begin_transaction().await.unwrap();
    let metadata = serde_json::to_string(&metadata_for(Uuid::new_v4(), TenantId::DEFAULT)).unwrap();
    client
        .execute(
            INSERT_EVENT,
            &[
                &stream.as_str(),
                &1_i32,
                &Uuid::new_v4(),
                &"OrderNoted",
                &1_i16,
                &"{}",
                &metadata.as_str(),
            ],
        )
        .await
        .unwrap();

    let (all, one) = tokio::time::timeout(Duration::from_secs(5), async {
        (
            store.read_all(0, 10).await.unwrap(),
            store.read_stream(&stream, 0).await.unwrap(),
        )
    })
    .await
    .expect("a read waited for the append");

    assert!(all.is_empty() && one.is_empty(), "read an uncommitted row");
}

pub(super) async fn an_append_that_outwaits_the_command_timeout_writes_nothing(server: Server) {
    let pool = server.fresh_database_with("Command Timeout=1").await;
    let store = SqlServerEventStore::new(pool.clone());
    let stream = order_stream();
    let other_host = holding(&pool, APPEND_LOCK_RESOURCE).await;

    let result = store.append(&stream, 0, &[event(&stream, 1, "{}")]).await;

    assert!(matches!(result, Err(AppendError::Storage(_))), "{result:?}");
    drop(other_host);
    // The session that timed out went with its request for the lock, so the next append gets it.
    store
        .append(&stream, 0, &[event(&stream, 1, "{}")])
        .await
        .unwrap();
    assert_eq!(count(&pool, EVENT_COUNT).await, 1);
}

pub(super) async fn an_append_cancelled_while_it_waits_writes_nothing(server: Server) {
    let (pool, store) = server.fresh_pool_and_store().await;
    let stream = order_stream();
    let other_host = holding(&pool, APPEND_LOCK_RESOURCE).await;
    let waiting = {
        let (store, stream) = (store.clone(), stream.clone());
        tokio::spawn(async move { store.append(&stream, 0, &[event(&stream, 1, "{}")]).await })
    };
    until_waiting(&pool, 1).await;

    waiting.abort();
    assert!(waiting.await.unwrap_err().is_cancelled());

    until_waiting(&pool, 0).await;
    drop(other_host);
    let after = event(&stream, 1, "{}");
    store
        .append(&stream, 0, std::slice::from_ref(&after))
        .await
        .unwrap();
    let read = store.read_stream(&stream, 0).await.unwrap();
    assert_eq!(read.len(), 1);
    assert_eq!(read[0].event_id, after.event_id);
}

pub(super) async fn an_append_cancelled_at_any_point_lands_whole_or_not_at_all(server: Server) {
    let (pool, store) = server.fresh_pool_and_store().await;
    let (mut landed, mut lost) = (0, 0);
    // Each append is cut a little later than the one before, from before it begins to after it
    // ends, so the cuts fall in every one of its round trips.
    for step in 0..120_u64 {
        let stream = order_stream();
        let events: Vec<_> = (1..=4)
            .map(|version| event(&stream, version, "{}"))
            .collect();
        let cut = Duration::from_micros(150 * step);
        let outcome = tokio::time::timeout(cut, store.append(&stream, 0, &events)).await;

        // The next append takes the lock after the cut one has let it go, so the cut one has
        // committed or rolled back by the time this one is done.
        let next = order_stream();
        store
            .append(&next, 0, &[event(&next, 1, "{}")])
            .await
            .unwrap();
        let logged = store.read_stream(&stream, 0).await.unwrap();
        match logged.len() {
            4 => landed += 1,
            0 => {
                assert!(outcome.is_err(), "an append that answered was lost");
                lost += 1;
            }
            part => panic!("{part} of 4 events landed when cut at {cut:?}"),
        }
    }
    assert!(
        landed > 0 && lost > 0,
        "the cuts missed: {landed} landed, {lost} lost"
    );
    assert_eq!(
        count(&pool, OUTBOX_COUNT).await,
        count(&pool, EVENT_COUNT).await
    );
}

// ---------------------------------------------------------------------------------------------
// Instants, windows and plans

// DATETIMEOFFSET(7) holds every DateTime exactly, so nothing is rounded and neither endpoint is
// an infinity, as they are in PostgreSQL.
pub(super) async fn a_datetimeoffset_keeps_every_tick_dotnet_holds(server: Server) {
    let (pool, store) = server.fresh_pool_and_store().await;
    let stream = order_stream();
    let instants = [
        "0001-01-01T00:00:00Z",
        "9999-12-31T23:59:59.9999999Z",
        "2026-03-14T10:00:00.1234567Z",
        "1999-12-31T23:59:59.0000001Z",
    ];
    for (version, text) in (1_i32..).zip(instants) {
        // Written by SQL from the text C# writes, so the read alone is under test.
        let metadata = serde_json::to_string(&metadata_for(Uuid::new_v4(), TenantId::DEFAULT))
            .unwrap()
            .replace("2026-03-16T08:15:42.987654Z", text);
        run_with(
            &pool,
            "INSERT INTO event_store.events \
                 (stream_id, stream_version, event_id, event_type, event_version, payload, \
                  metadata, occurred_utc) \
             VALUES (@P1, @P2, @P3, 'OrderNoted', 1, '{}', @P4, CONVERT(DATETIMEOFFSET, @P5))",
            &[
                &stream.as_str(),
                &version,
                &Uuid::new_v4(),
                &metadata.as_str(),
                &text,
            ],
        )
        .await;
    }

    let read = store.read_stream(&stream, 0).await.unwrap();

    for (stored, text) in read.iter().zip(instants) {
        assert_eq!(stored.occurred_utc.to_string(), text);
        assert_eq!(stored.metadata.occurred_utc.to_string(), text);
    }
    assert_eq!(read[0].occurred_utc, Timestamp::MIN);
    assert_eq!(read[1].occurred_utc, Timestamp::MAX);

    // Written by the adapter, the first instant of all reads back too.
    let earliest = order_stream();
    let mut written = event(&earliest, 1, "{}");
    written.occurred_utc = Timestamp::MIN;
    written.metadata.occurred_utc = Timestamp::MIN;
    store
        .append(&earliest, 0, std::slice::from_ref(&written))
        .await
        .unwrap();
    assert_eq!(
        store.read_stream(&earliest, 0).await.unwrap()[0].occurred_utc,
        Timestamp::MIN
    );
}

// The row past the window only says the stream holds more, as in C#'s bounded reader, so its
// metadata, which no reader could turn into an envelope, fails only a window that reaches it.
pub(super) async fn a_window_never_reads_the_row_past_it(server: Server) {
    let (pool, store) = server.fresh_pool_and_store().await;
    let stream = order_stream();
    let written = [event(&stream, 1, "{}"), event(&stream, 2, "{}")];
    store.append(&stream, 0, &written).await.unwrap();
    insert(&pool, &stream, 3, ("OrderNoted", 1), "{}", "{}").await;

    let window = store.read_stream_window(&stream, 2).await.unwrap();
    assert_eq!(
        window
            .events
            .iter()
            .map(|event| event.event_id)
            .collect::<Vec<_>>(),
        [written[0].event_id, written[1].event_id]
    );
    assert!(window.has_more);

    let reaching = store.read_stream_window(&stream, 3).await;
    assert!(
        matches!(reaching, Err(ReadError::MalformedRow { .. })),
        "{reaching:?}"
    );
}

// A key compared as NVARCHAR would convert the column and scan its index, and nothing but the
// plan shows it. The plans here are the ones the server made for the adapter's own statements.
pub(super) async fn reads_and_cancellations_seek_their_index(server: Server) {
    use kernel::DelayQueue as _;

    let (pool, store) = server.fresh_pool_and_store().await;
    let metadata = serde_json::to_string(&metadata_for(Uuid::new_v4(), TenantId::DEFAULT)).unwrap();
    run_with(
        &pool,
        "INSERT INTO event_store.events \
             (stream_id, stream_version, event_id, event_type, event_version, payload, metadata, \
              occurred_utc) \
         SELECT TOP (5000) CONCAT('order:', NEWID()), 1, NEWID(), 'OrderNoted', 1, '{}', @P1, \
                SYSUTCDATETIME() \
         FROM sys.all_objects a CROSS JOIN sys.all_objects b; \
         INSERT INTO event_store.delayed_commands \
             (tenant_id, fire_at_utc, command_type, command_payload, correlation_id, \
              causation_id, actor_id, service_name, idempotency_key, scheduled_by_stream_id, \
              scheduled_by_step) \
         SELECT TOP (5000) NEWID(), SYSUTCDATETIME(), 'c', '{}', NEWID(), NEWID(), NEWID(), 's', \
                CONCAT('k', NEWID()), CONCAT('pm-return:', NEWID()), 'step' \
         FROM sys.all_objects a CROSS JOIN sys.all_objects b",
        &[&metadata.as_str()],
    )
    .await;
    let stream = order_stream();
    store
        .append(&stream, 0, &[event(&stream, 1, "{}")])
        .await
        .unwrap();
    store.read_stream(&stream, 0).await.unwrap();
    store.read_stream_window(&stream, 5).await.unwrap();
    super::delay_queue::pinned(pool.clone())
        .cancel(&workflow_stream(), "step", "why")
        .await
        .unwrap();

    let plans = run(
        &pool,
        "SELECT t.text, CONVERT(NVARCHAR(MAX), p.query_plan) \
         FROM sys.dm_exec_cached_plans c \
         CROSS APPLY sys.dm_exec_sql_text(c.plan_handle) t \
         CROSS APPLY sys.dm_exec_query_plan(c.plan_handle) p \
         WHERE p.dbid = DB_ID() AND t.text LIKE '%CONVERT(VARCHAR(8000), @P%' \
           AND t.text NOT LIKE '%dm_exec_cached_plans%'",
    )
    .await;

    let mut seeks = Vec::new();
    for plan in &plans {
        let text: &str = plan.get(0).unwrap();
        let xml: &str = plan.get(1).unwrap();
        for scan in ["\"Index Scan\"", "\"Clustered Index Scan\""] {
            assert!(
                !xml.contains(&format!("PhysicalOp={scan}")),
                "{scan} in the plan of {text}"
            );
        }
        for index in ["uq_events_stream_version", "ix_delayed_commands_by_stream"] {
            if xml.contains("PhysicalOp=\"Index Seek\"") && xml.contains(index) {
                seeks.push(index);
            }
        }
    }
    seeks.sort_unstable();
    assert_eq!(
        seeks,
        [
            "ix_delayed_commands_by_stream",
            "uq_events_stream_version",
            "uq_events_stream_version",
            "uq_events_stream_version",
        ],
        "one plan each for the cancellation, the append, the read and the window"
    );
}

// ---------------------------------------------------------------------------------------------
// Support

const INSERT_EVENT: &str = "INSERT INTO event_store.events \
         (stream_id, stream_version, event_id, event_type, event_version, payload, metadata, \
          occurred_utc) \
     VALUES (@P1, @P2, @P3, @P4, @P5, @P6, @P7, SYSUTCDATETIME())";

/// An event row written around the adapter, of a stored type and schema version.
async fn insert(
    pool: &SqlServerPool,
    stream: &StreamId,
    version: i32,
    (event_type, event_version): (&str, i16),
    payload: &str,
    metadata: &str,
) {
    run_with(
        pool,
        INSERT_EVENT,
        &[
            &stream.as_str(),
            &version,
            &Uuid::new_v4(),
            &event_type,
            &event_version,
            &payload,
            &metadata,
        ],
    )
    .await;
}
