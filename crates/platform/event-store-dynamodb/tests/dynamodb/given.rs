//! Events to append, and the table's rows as they are.

use dynamodb_testing::Table;
use event_store_dynamodb::DynamoDbSettings;
use kernel::{EventMetadata, EventStore, NewEvent, StreamId, StreamPrefix, TenantId, Timestamp};
use uuid::Uuid;

const ORDER: StreamPrefix = StreamPrefix::aggregate("order");
const RETURN: StreamPrefix = StreamPrefix::process_manager("pm-return");

pub(crate) fn order() -> StreamId {
    StreamId::new(ORDER, TenantId::DEFAULT, Uuid::new_v4())
}

pub(crate) fn workflow() -> StreamId {
    StreamId::new(RETURN, TenantId::DEFAULT, Uuid::new_v4())
}

pub(crate) fn at(text: &str) -> Timestamp {
    Timestamp::parse(text).unwrap()
}

/// The event at `version` of a stream, its payload naming the version.
pub(crate) fn event(stream: &StreamId, version: u32) -> NewEvent {
    let event_id = Uuid::new_v4();
    let occurred_utc = at("2026-03-14T09:30:05.25Z");
    NewEvent {
        stream_id: stream.clone(),
        stream_version: version,
        event_id,
        event_type: "OrderNoted".to_owned(),
        event_version: 1,
        payload: format!(r#"{{"version":{version}}}"#),
        metadata: EventMetadata {
            event_id,
            correlation_id: Uuid::new_v4(),
            causation_id: Uuid::new_v4(),
            actor_id: Uuid::new_v4(),
            source: "Test".to_owned(),
            occurred_utc,
            tenant: stream.tenant(),
            idempotency_key: None,
            command_fingerprint: None,
        },
        occurred_utc,
    }
}

/// The events of a stream from one version to another.
pub(crate) fn events(stream: &StreamId, from: u32, to: u32) -> Vec<NewEvent> {
    (from..=to).map(|version| event(stream, version)).collect()
}

/// Appends events to the end of a stream, whoever's it is.
pub(crate) async fn append(store: &impl EventStore, stream: &StreamId, after: u32, count: u32) {
    let batch = events(stream, after + 1, after + count);
    if stream.is_process_manager() {
        store
            .append_process_manager_events(stream, after, &batch)
            .await
            .unwrap();
    } else {
        store.append(stream, after, &batch).await.unwrap();
    }
}

/// The table a connection's settings name, to see and write rows as they are.
pub(crate) fn table(settings: &DynamoDbSettings) -> Table {
    Table::at(settings.service_url(), settings.table())
}
