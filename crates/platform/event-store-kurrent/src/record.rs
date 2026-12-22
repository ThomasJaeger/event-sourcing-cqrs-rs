//! An event as a KurrentDB record: C#'s `BuildEventData` and `KurrentEventHydration`.

use kernel::{
    EventMetadata, NewEvent, ReadError, RecordedEvent, StreamId, Timestamp, as_system_text_json,
};
use kurrentdb::{EventData, ResolvedEvent};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use crate::KurrentError;

/// The metadata slot: what KurrentDB has no field for, with the event's own metadata. C#'s
/// `StoredEventMetadata`.
#[derive(Serialize, Deserialize)]
struct StoredMetadata {
    event_version: u16,
    occurred_utc: Timestamp,
    metadata: EventMetadata,
}

/// The record an event is written as, its JSON in the text C# writes.
pub(crate) fn event_data(event: &NewEvent) -> Result<EventData, KurrentError> {
    let stored = serde_json::to_string(&StoredMetadata {
        event_version: event.event_version,
        occurred_utc: event.occurred_utc,
        metadata: event.metadata.clone(),
    })?;
    let payload = RawValue::from_string(as_system_text_json(&event.payload))?;
    Ok(EventData::json(&event.event_type, &payload)?
        .id(event.event_id)
        .metadata(as_system_text_json(&stored).into()))
}

/// The commit position, which C# uses as the global position.
pub(crate) fn global_position(resolved: &ResolvedEvent) -> Result<i64, KurrentError> {
    let commit = resolved.get_original_event().position.commit;
    i64::try_from(commit).map_err(|_| KurrentError::PositionOutOfRange(commit))
}

/// Refuses an event that shares the position of the one before it. A checkpoint on that position
/// could not tell which of the two was delivered.
pub(crate) fn follows(previous: Option<i64>, position: i64) -> Result<(), KurrentError> {
    if previous == Some(position) {
        return Err(KurrentError::SharedPosition(position));
    }
    Ok(())
}

pub(crate) fn recorded(resolved: &ResolvedEvent) -> Result<RecordedEvent, ReadError> {
    let global_position =
        global_position(resolved).map_err(|error| ReadError::Storage(Box::new(error)))?;
    let malformed = |reason: String| ReadError::MalformedRow {
        global_position,
        reason,
    };
    let record = resolved.get_original_event();
    let stored = serde_json::from_slice::<StoredMetadata>(&record.custom_metadata)
        .map_err(|error| malformed(format!("metadata does not read: {error}")))?;
    Ok(RecordedEvent {
        global_position,
        stream_id: StreamId::parse(record.stream_id())
            .map_err(|error| malformed(error.to_string()))?,
        // Revisions count from zero and versions from one.
        stream_version: record
            .revision
            .checked_add(1)
            .and_then(|version| u32::try_from(version).ok())
            .ok_or_else(|| malformed(format!("revision {} is too high", record.revision)))?,
        event_id: record.id,
        event_type: record.event_type.clone(),
        event_version: stored.event_version,
        payload: String::from_utf8(record.data.to_vec())
            .map_err(|error| malformed(format!("payload does not read: {error}")))?,
        metadata: stored.metadata,
        occurred_utc: stored.occurred_utc,
    })
}

#[cfg(test)]
#[allow(
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]
mod tests {
    use super::*;

    // No node shares a position between two events today, so only this shows what would happen.
    #[test]
    fn an_event_may_not_share_the_position_of_the_one_before_it() {
        assert!(follows(None, 7).is_ok());
        assert!(follows(Some(6), 7).is_ok());
        assert!(matches!(
            follows(Some(7), 7),
            Err(KurrentError::SharedPosition(7))
        ));
    }
}
