//! One function per promise of the [`EventStore`] port. Each takes a fresh, empty store.
//!
//! Payloads are compared as JSON values, not as text: PostgreSQL's `jsonb` reorders keys and
//! drops whitespace, and neither change is a change to the event. Number text is the exception,
//! pinned by its own case, because the decimal scale is part of the wire contract.

use kernel::{
    AppendError, EventMetadata, EventStore, InvalidAppend, NewEvent, ReadError, RecordedEvent,
    StreamId, StreamPrefix, StreamWindow, TenantId, Timestamp,
};
use serde_json::Value;
use uuid::Uuid;

const CONTRACT: StreamPrefix = StreamPrefix::aggregate("contract");
const CONTRACT_WORKFLOW: StreamPrefix = StreamPrefix::process_manager("pm-contract");

fn new_stream() -> StreamId {
    StreamId::new(CONTRACT, TenantId::DEFAULT, Uuid::new_v4())
}

fn new_process_manager_stream() -> StreamId {
    StreamId::new(CONTRACT_WORKFLOW, TenantId::DEFAULT, Uuid::new_v4())
}

// A whole-microsecond instant with every microsecond digit in use, so a store that drops or
// rounds any of them fails the comparison.
fn instant() -> Timestamp {
    Timestamp::parse("2026-03-14T09:30:05.123456Z").unwrap()
}

fn event(stream: &StreamId, version: u32, note: &str) -> NewEvent {
    event_with_payload(
        stream,
        version,
        &serde_json::json!({ "note": note }).to_string(),
    )
}

fn event_with_payload(stream: &StreamId, version: u32, payload: &str) -> NewEvent {
    let event_id = Uuid::new_v4();
    NewEvent {
        stream_id: stream.clone(),
        stream_version: version,
        event_id,
        event_type: "ContractNoted".to_owned(),
        event_version: 1,
        payload: payload.to_owned(),
        metadata: EventMetadata {
            event_id,
            correlation_id: Uuid::new_v4(),
            causation_id: Uuid::new_v4(),
            actor_id: Uuid::new_v4(),
            source: "Contract".to_owned(),
            occurred_utc: instant(),
            tenant: stream.tenant(),
            idempotency_key: None,
            command_fingerprint: None,
        },
        occurred_utc: instant(),
    }
}

fn json(text: &str) -> Value {
    serde_json::from_str(text).unwrap()
}

fn assert_same(recorded: &RecordedEvent, written: &NewEvent) {
    assert_eq!(recorded.stream_id, written.stream_id, "stream id");
    assert_eq!(
        recorded.stream_version, written.stream_version,
        "stream version"
    );
    assert_eq!(recorded.event_id, written.event_id, "event id");
    assert_eq!(recorded.event_type, written.event_type, "event type");
    assert_eq!(
        recorded.event_version, written.event_version,
        "schema version"
    );
    assert_eq!(json(&recorded.payload), json(&written.payload), "payload");
    assert_eq!(recorded.metadata, written.metadata, "metadata");
    assert_eq!(recorded.occurred_utc, written.occurred_utc, "occurred_utc");
}

fn assert_all_same(recorded: &[RecordedEvent], written: &[&NewEvent]) {
    assert_eq!(recorded.len(), written.len(), "event count");
    for (recorded, written) in recorded.iter().zip(written) {
        assert_same(recorded, written);
    }
    assert!(
        recorded
            .windows(2)
            .all(|pair| pair[0].global_position < pair[1].global_position),
        "global positions must rise: {:?}",
        recorded
            .iter()
            .map(|event| event.global_position)
            .collect::<Vec<_>>()
    );
    assert!(
        recorded.iter().all(|event| event.global_position > 0),
        "positions start above zero"
    );
}

fn event_ids(events: &[RecordedEvent]) -> Vec<Uuid> {
    events.iter().map(|event| event.event_id).collect()
}

async fn append<S: EventStore>(store: &S, stream: &StreamId, expected: u32, events: &[NewEvent]) {
    store.append(stream, expected, events).await.unwrap();
}

pub(crate) async fn append_then_read_returns_the_same_events_in_order<S: EventStore>(store: S) {
    let stream = new_stream();
    let events = [
        event(&stream, 1, "one"),
        event(&stream, 2, "two"),
        event(&stream, 3, "three"),
    ];
    append(&store, &stream, 0, &events).await;

    let read = store.read_stream(&stream, 0).await.unwrap();
    assert_all_same(&read, &events.iter().collect::<Vec<_>>());
}

pub(crate) async fn reading_a_stream_that_does_not_exist_returns_nothing<S: EventStore>(store: S) {
    assert!(
        store
            .read_stream(&new_stream(), 0)
            .await
            .unwrap()
            .is_empty()
    );
}

pub(crate) async fn reading_after_a_version_returns_only_the_tail<S: EventStore>(store: S) {
    let stream = new_stream();
    let events = [
        event(&stream, 1, "one"),
        event(&stream, 2, "two"),
        event(&stream, 3, "three"),
    ];
    append(&store, &stream, 0, &events).await;

    let tail = store.read_stream(&stream, 1).await.unwrap();
    assert_all_same(&tail, &[&events[1], &events[2]]);
    assert!(store.read_stream(&stream, 3).await.unwrap().is_empty());
}

pub(crate) async fn a_window_holds_the_first_events_and_says_whether_more_follow<S: EventStore>(
    store: S,
) {
    let stream = new_stream();
    let other = new_stream();
    let events = [
        event(&stream, 1, "one"),
        event(&stream, 2, "two"),
        event(&stream, 3, "three"),
    ];
    append(&store, &stream, 0, &events).await;
    append(&store, &other, 0, &[event(&other, 1, "elsewhere")]).await;

    let short = store.read_stream_window(&stream, 2).await.unwrap();
    assert_all_same(&short.events, &[&events[0], &events[1]]);
    assert!(
        short.has_more,
        "a window shorter than the stream says more follow"
    );

    for max_count in [3, 500, u32::MAX] {
        let whole = store.read_stream_window(&stream, max_count).await.unwrap();
        assert_all_same(&whole.events, &[&events[0], &events[1], &events[2]]);
        assert!(
            !whole.has_more,
            "a window of {max_count} holds the whole stream and says nothing follows"
        );
    }

    let none = store.read_stream_window(&stream, 0).await.unwrap();
    assert!(none.events.is_empty(), "a window of none holds no event");
    assert!(
        none.has_more,
        "a window of none still says the stream has events"
    );
}

pub(crate) async fn a_window_on_a_stream_that_does_not_exist_is_empty<S: EventStore>(store: S) {
    for max_count in [0, 1, 500] {
        assert_eq!(
            store
                .read_stream_window(&new_stream(), max_count)
                .await
                .unwrap(),
            StreamWindow::default(),
            "a window of {max_count}"
        );
    }
}

pub(crate) async fn a_second_append_continues_from_the_head<S: EventStore>(store: S) {
    let stream = new_stream();
    let first = [event(&stream, 1, "one"), event(&stream, 2, "two")];
    let second = [event(&stream, 3, "three")];
    append(&store, &stream, 0, &first).await;
    append(&store, &stream, 2, &second).await;

    let read = store.read_stream(&stream, 0).await.unwrap();
    assert_all_same(&read, &[&first[0], &first[1], &second[0]]);
}

pub(crate) async fn a_stale_expected_version_is_a_concurrency_conflict_that_writes_nothing<
    S: EventStore,
>(
    store: S,
) {
    let stream = new_stream();
    let winner = [event(&stream, 1, "one"), event(&stream, 2, "two")];
    append(&store, &stream, 0, &winner).await;

    let loser = [event(&stream, 2, "late")];
    let result = store.append(&stream, 1, &loser).await;
    match result {
        Err(AppendError::Concurrency {
            stream: conflicted,
            expected_version: 1,
        }) => {
            assert_eq!(conflicted, stream);
        }
        other => panic!("expected a concurrency conflict at version 1, got {other:?}"),
    }
    let read = store.read_stream(&stream, 0).await.unwrap();
    assert_eq!(event_ids(&read), [winner[0].event_id, winner[1].event_id]);
    assert_eq!(
        event_ids(&store.read_all(0, 100).await.unwrap()),
        event_ids(&read)
    );
}

pub(crate) async fn an_expected_version_ahead_of_the_head_cannot_create_a_gap<S: EventStore>(
    store: S,
) {
    let stream = new_stream();
    let first = [event(&stream, 1, "first")];
    append(&store, &stream, 0, &first).await;

    let third = [event(&stream, 3, "third")];
    let result = store.append(&stream, 2, &third).await;
    assert!(
        matches!(
            result,
            Err(AppendError::Concurrency {
                expected_version: 2,
                ..
            })
        ),
        "expected a concurrency conflict at version 2, got {result:?}"
    );
    assert_eq!(
        event_ids(&store.read_stream(&stream, 0).await.unwrap()),
        [first[0].event_id]
    );
    assert_eq!(
        event_ids(&store.read_all(0, 100).await.unwrap()),
        [first[0].event_id]
    );
}

pub(crate) async fn a_malformed_batch_is_refused_before_any_event_is_written<S: EventStore>(
    store: S,
) {
    let stream = new_stream();

    let gap = [event(&stream, 1, "one"), event(&stream, 3, "three")];
    let result = store.append(&stream, 0, &gap).await;
    assert!(
        matches!(
            result,
            Err(AppendError::Invalid(InvalidAppend::NotContiguous {
                index: 1,
                ..
            }))
        ),
        "a gap at index 1, got {result:?}"
    );

    let not_an_object = [
        event(&stream, 1, "one"),
        event_with_payload(&stream, 2, "[1,2]"),
    ];
    let result = store.append(&stream, 0, &not_an_object).await;
    assert!(
        matches!(
            result,
            Err(AppendError::Invalid(InvalidAppend::PayloadNotAnObject {
                index: 1
            }))
        ),
        "a non-object payload at index 1, got {result:?}"
    );

    let mut too_precise = event(&stream, 1, "one");
    too_precise.occurred_utc = Timestamp::parse("2026-03-14T09:30:05.1234567Z").unwrap();
    let result = store.append(&stream, 0, &[too_precise]).await;
    assert!(
        matches!(
            result,
            Err(AppendError::Invalid(
                InvalidAppend::SubMicrosecondTimestamp { .. }
            ))
        ),
        "a sub-microsecond timestamp, got {result:?}"
    );

    assert!(store.read_stream(&stream, 0).await.unwrap().is_empty());
    assert!(store.read_all(0, 100).await.unwrap().is_empty());
}

// The C# suite pins only that a reused id is never reported as a concurrency conflict. Every
// Rust adapter whose engine keeps ids unique owes the stronger, named error, so callers can tell a
// writer defect from a race.
pub(crate) async fn a_reused_event_id_is_refused_and_is_not_a_concurrency_conflict<
    S: EventStore,
>(
    store: S,
) {
    let first_stream = new_stream();
    let original = event(&first_stream, 1, "original");
    append(&store, &first_stream, 0, std::slice::from_ref(&original)).await;

    let second_stream = new_stream();
    let mut collision = event(&second_stream, 1, "collision");
    collision.event_id = original.event_id;
    collision.metadata.event_id = original.event_id;
    let result = store.append(&second_stream, 0, &[collision]).await;
    match result {
        Err(AppendError::DuplicateEventId { stream }) => assert_eq!(stream, second_stream),
        other => panic!("expected DuplicateEventId, got {other:?}"),
    }
    assert!(
        store
            .read_stream(&second_stream, 0)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        event_ids(&store.read_all(0, 100).await.unwrap()),
        [original.event_id]
    );
}

pub(crate) async fn a_batch_that_repeats_an_event_id_writes_nothing<S: EventStore>(store: S) {
    let stream = new_stream();
    let first = event(&stream, 1, "one");
    let mut repeat = event(&stream, 2, "two");
    repeat.event_id = first.event_id;
    repeat.metadata.event_id = first.event_id;

    let result = store.append(&stream, 0, &[first, repeat]).await;
    assert!(
        matches!(result, Err(AppendError::DuplicateEventId { .. })),
        "expected DuplicateEventId, got {result:?}"
    );
    assert!(store.read_stream(&stream, 0).await.unwrap().is_empty());
    assert!(store.read_all(0, 100).await.unwrap().is_empty());
}

pub(crate) async fn an_empty_batch_is_a_no_op<S: EventStore>(store: S) {
    let stream = new_stream();
    append(&store, &stream, 0, &[]).await;
    assert!(store.read_stream(&stream, 0).await.unwrap().is_empty());
    assert!(store.read_all(0, 100).await.unwrap().is_empty());

    // Nothing is written, so there is nothing for a stale version to protect.
    append(&store, &stream, 0, &[event(&stream, 1, "one")]).await;
    for expected_version in [0, 1, 5] {
        append(&store, &stream, expected_version, &[]).await;
    }
    assert_eq!(store.read_all(0, 100).await.unwrap().len(), 1);
}

pub(crate) async fn read_all_spans_streams_in_commit_order_and_resumes_after_a_position<
    S: EventStore,
>(
    store: S,
) {
    let a = new_stream();
    let b = new_stream();
    let a1 = event(&a, 1, "a1");
    let a2 = event(&a, 2, "a2");
    let b1 = event(&b, 1, "b1");
    let a3 = event(&a, 3, "a3");
    append(&store, &a, 0, &[a1.clone(), a2.clone()]).await;
    append(&store, &b, 0, std::slice::from_ref(&b1)).await;
    append(&store, &a, 2, std::slice::from_ref(&a3)).await;

    let all = store.read_all(0, 100).await.unwrap();
    assert_all_same(&all, &[&a1, &a2, &b1, &a3]);

    let after_a2 = store.read_all(all[1].global_position, 100).await.unwrap();
    assert_all_same(&after_a2, &[&b1, &a3]);
    assert!(
        store
            .read_all(all[3].global_position, 100)
            .await
            .unwrap()
            .is_empty()
    );
}

pub(crate) async fn read_all_returns_at_most_the_requested_count<S: EventStore>(store: S) {
    let stream = new_stream();
    let events = [
        event(&stream, 1, "one"),
        event(&stream, 2, "two"),
        event(&stream, 3, "three"),
    ];
    append(&store, &stream, 0, &events).await;

    let page = store.read_all(0, 2).await.unwrap();
    assert_all_same(&page, &[&events[0], &events[1]]);
    let rest = store.read_all(page[1].global_position, 2).await.unwrap();
    assert_all_same(&rest, &[&events[2]]);
    assert!(store.read_all(0, 0).await.unwrap().is_empty());
}

pub(crate) async fn text_outside_ascii_round_trips_exactly<S: EventStore>(store: S) {
    let stream = new_stream();
    let text = "Zürich ✓ 東京 «quoted» <b>&amp;</b> \"escaped\" \\ tab\tend 🚚";
    let mut written = event(&stream, 1, text);
    written.metadata.source = "Wörker ✓".to_owned();
    written.metadata.idempotency_key = Some("schlüssel-🔑".to_owned());
    append(&store, &stream, 0, std::slice::from_ref(&written)).await;

    let read = store.read_stream(&stream, 0).await.unwrap();
    assert_all_same(&read, &[&written]);
    assert_eq!(json(&read[0].payload)["note"], text);
}

pub(crate) async fn decimal_text_in_a_payload_keeps_its_digits<S: EventStore>(store: S) {
    let stream = new_stream();
    let payload = r#"{"amount":12.50,"largest":99999999999999.9999,"whole":20.00}"#;
    append(
        &store,
        &stream,
        0,
        &[event_with_payload(&stream, 1, payload)],
    )
    .await;

    let read = store.read_stream(&stream, 0).await.unwrap();
    for digits in ["12.50", "99999999999999.9999", "20.00"] {
        assert!(
            read[0].payload.contains(digits),
            "{digits} lost in {}",
            read[0].payload
        );
    }
}

pub(crate) async fn a_tenant_stream_keeps_its_tenant<S: EventStore>(store: S) {
    let tenant = TenantId::new(Uuid::new_v4()).unwrap();
    let stream = StreamId::new(CONTRACT, tenant, Uuid::new_v4());
    let written = event(&stream, 1, "tenant");
    append(&store, &stream, 0, std::slice::from_ref(&written)).await;

    let read = store.read_stream(&stream, 0).await.unwrap();
    assert_all_same(&read, &[&written]);
    assert_eq!(read[0].stream_id.tenant(), tenant);
    assert_eq!(read[0].metadata.tenant, tenant);
    assert!(
        store
            .read_stream(&new_stream(), 0)
            .await
            .unwrap()
            .is_empty()
    );
}

// ---------------------------------------------------------------------------------------------
// Process-manager streams (the C# reference's ADRs 0012 and 0013)

pub(crate) async fn a_process_manager_stream_appends_and_reads_back_in_order<S: EventStore>(
    store: S,
) {
    let stream = new_process_manager_stream();
    let first = [event(&stream, 1, "started"), event(&stream, 2, "waiting")];
    let second = [event(&stream, 3, "done")];
    store
        .append_process_manager_events(&stream, 0, &first)
        .await
        .unwrap();
    store
        .append_process_manager_events(&stream, 2, &second)
        .await
        .unwrap();

    let read = store.read_process_manager_stream(&stream, 0).await.unwrap();
    assert_all_same(&read, &[&first[0], &first[1], &second[0]]);
    let tail = store.read_process_manager_stream(&stream, 2).await.unwrap();
    assert_all_same(&tail, &[&second[0]]);
}

pub(crate) async fn process_manager_events_never_reach_read_all<S: EventStore>(store: S) {
    let workflow = new_process_manager_stream();
    let aggregate = new_stream();
    let aggregate_event = event(&aggregate, 1, "aggregate");
    store
        .append_process_manager_events(&workflow, 0, &[event(&workflow, 1, "workflow")])
        .await
        .unwrap();
    append(
        &store,
        &aggregate,
        0,
        std::slice::from_ref(&aggregate_event),
    )
    .await;

    let all = store.read_all(0, 100).await.unwrap();
    assert_eq!(event_ids(&all), [aggregate_event.event_id]);
}

pub(crate) async fn each_append_path_refuses_the_other_kind_of_stream<S: EventStore>(store: S) {
    let workflow = new_process_manager_stream();
    let result = store
        .append(&workflow, 0, &[event(&workflow, 1, "misrouted")])
        .await;
    assert!(
        matches!(
            result,
            Err(AppendError::Invalid(
                InvalidAppend::ProcessManagerStream { .. }
            ))
        ),
        "the aggregate append took a process-manager stream: {result:?}"
    );

    let aggregate = new_stream();
    let result = store
        .append_process_manager_events(&aggregate, 0, &[event(&aggregate, 1, "misrouted")])
        .await;
    assert!(
        matches!(
            result,
            Err(AppendError::Invalid(
                InvalidAppend::NotAProcessManagerStream { .. }
            ))
        ),
        "the process-manager append took an aggregate stream: {result:?}"
    );

    assert!(
        store
            .read_process_manager_stream(&workflow, 0)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(store.read_stream(&aggregate, 0).await.unwrap().is_empty());
}

pub(crate) async fn reading_an_aggregate_stream_as_a_process_manager_is_refused<S: EventStore>(
    store: S,
) {
    let aggregate = new_stream();
    append(&store, &aggregate, 0, &[event(&aggregate, 1, "aggregate")]).await;

    let result = store.read_process_manager_stream(&aggregate, 0).await;
    match result {
        Err(ReadError::NotAProcessManagerStream { stream }) => assert_eq!(stream, aggregate),
        other => panic!("expected NotAProcessManagerStream, got {other:?}"),
    }
}

pub(crate) async fn a_stale_expected_version_on_a_process_manager_stream_writes_nothing<
    S: EventStore,
>(
    store: S,
) {
    let stream = new_process_manager_stream();
    let winner = [event(&stream, 1, "winner")];
    store
        .append_process_manager_events(&stream, 0, &winner)
        .await
        .unwrap();

    let result = store
        .append_process_manager_events(&stream, 0, &[event(&stream, 1, "loser")])
        .await;
    match result {
        Err(AppendError::Concurrency {
            stream: conflicted,
            expected_version: 0,
        }) => assert_eq!(conflicted, stream),
        other => panic!("expected a concurrency conflict at version 0, got {other:?}"),
    }
    assert_eq!(
        event_ids(&store.read_process_manager_stream(&stream, 0).await.unwrap()),
        [winner[0].event_id]
    );
}

// Both paths write one log, so an event id is unique across aggregate and workflow streams alike.
pub(crate) async fn a_process_manager_event_cannot_reuse_an_aggregate_event_id<S: EventStore>(
    store: S,
) {
    let aggregate = new_stream();
    let original = event(&aggregate, 1, "original");
    append(&store, &aggregate, 0, std::slice::from_ref(&original)).await;

    let workflow = new_process_manager_stream();
    let mut collision = event(&workflow, 1, "collision");
    collision.event_id = original.event_id;
    collision.metadata.event_id = original.event_id;
    let result = store
        .append_process_manager_events(&workflow, 0, &[collision])
        .await;
    match result {
        Err(AppendError::DuplicateEventId { stream }) => assert_eq!(stream, workflow),
        other => panic!("expected DuplicateEventId, got {other:?}"),
    }
    assert!(
        store
            .read_process_manager_stream(&workflow, 0)
            .await
            .unwrap()
            .is_empty()
    );
}
