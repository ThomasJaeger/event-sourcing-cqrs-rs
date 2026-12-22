//! An event as the attributes C#'s adapter keeps of it, the same on its stream's row and the log's.

use aws_sdk_dynamodb::types::AttributeValue;
use kernel::{
    EventMetadata, NewEvent, ReadError, RecordedEvent, StreamId, Timestamp, as_system_text_json,
};
use uuid::Uuid;

use crate::connection::DynamoDbError;
use crate::schema::{
    EVENT_ID, EVENT_TYPE, EVENT_VERSION, Item, METADATA, OCCURRED_UTC, PAYLOAD, POSITION,
    STREAM_ID, TENANT, TYPE_NAME, VERSION, number, text, whole,
};

/// Every attribute but the row's key, its JSON in the text C# writes.
pub(crate) fn attributes(event: &NewEvent, position: i64) -> Result<Item, DynamoDbError> {
    let metadata = serde_json::to_string(&event.metadata)?;
    Ok([
        (STREAM_ID, text(event.stream_id.as_str())),
        (VERSION, number(event.stream_version)),
        (EVENT_ID, text(event.event_id.to_string())),
        (EVENT_TYPE, text(&event.event_type)),
        (EVENT_VERSION, number(event.event_version)),
        (PAYLOAD, text(as_system_text_json(&event.payload))),
        (METADATA, text(as_system_text_json(&metadata))),
        (OCCURRED_UTC, text(round_trip(event.occurred_utc))),
        (POSITION, number(position)),
        (TYPE_NAME, text(&event.event_type)),
        (
            TENANT,
            text(event.metadata.tenant.as_uuid().simple().to_string()),
        ),
    ]
    .into_iter()
    .map(|(name, value)| (name.to_owned(), value))
    .collect())
}

/// .NET's round-trip form ("O"), which always writes the seven digits of a tick.
fn round_trip(instant: Timestamp) -> String {
    let text = instant.to_string();
    let text = text.trim_end_matches('Z');
    let (seconds, fraction) = text.split_once('.').unwrap_or((text, ""));
    format!("{seconds}.{fraction:0<7}Z")
}

pub(crate) fn recorded(item: &Item) -> Result<RecordedEvent, ReadError> {
    let row = Row {
        item,
        position: whole(item, POSITION).unwrap_or_default(),
    };
    let global_position = whole(item, POSITION).ok_or_else(|| row.unreadable(POSITION))?;
    let metadata = serde_json::from_str::<EventMetadata>(row.text(METADATA)?)
        .map_err(|error| row.malformed(format!("metadata does not read: {error}")))?;
    Ok(RecordedEvent {
        global_position,
        stream_id: StreamId::parse(row.text(STREAM_ID)?)
            .map_err(|error| row.malformed(error.to_string()))?,
        stream_version: row.number(VERSION)?,
        event_id: row
            .text(EVENT_ID)?
            .parse::<Uuid>()
            .map_err(|_| row.unreadable(EVENT_ID))?,
        event_type: row.text(EVENT_TYPE)?.to_owned(),
        event_version: row.number(EVENT_VERSION)?,
        payload: row.text(PAYLOAD)?.to_owned(),
        metadata,
        occurred_utc: Timestamp::parse(row.text(OCCURRED_UTC)?)
            .map_err(|_| row.unreadable(OCCURRED_UTC))?,
    })
}

/// A row being read, and the position that names it in an error.
struct Row<'a> {
    item: &'a Item,
    position: i64,
}

impl Row<'_> {
    fn text(&self, name: &str) -> Result<&str, ReadError> {
        self.item
            .get(name)
            .and_then(|value| value.as_s().ok())
            .map(String::as_str)
            .ok_or_else(|| self.unreadable(name))
    }

    fn number<T: std::str::FromStr>(&self, name: &str) -> Result<T, ReadError> {
        self.item
            .get(name)
            .and_then(|value: &AttributeValue| value.as_n().ok())
            .and_then(|digits| digits.parse().ok())
            .ok_or_else(|| self.unreadable(name))
    }

    fn unreadable(&self, name: &str) -> ReadError {
        self.malformed(format!("{name} is missing or does not read"))
    }

    fn malformed(&self, reason: String) -> ReadError {
        ReadError::MalformedRow {
            global_position: self.position,
            reason,
        }
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]
mod tests {
    use super::*;

    #[test]
    fn an_instant_is_written_with_the_seven_digits_of_a_tick() {
        for (wire, written) in [
            ("2026-03-14T09:30:05Z", "2026-03-14T09:30:05.0000000Z"),
            ("2026-03-14T09:30:05.25Z", "2026-03-14T09:30:05.2500000Z"),
            (
                "2026-03-14T09:30:05.1234567Z",
                "2026-03-14T09:30:05.1234567Z",
            ),
            ("0001-01-01T00:00:00Z", "0001-01-01T00:00:00.0000000Z"),
        ] {
            let instant = Timestamp::parse(wire).unwrap();
            assert_eq!(round_trip(instant), written);
            assert_eq!(Timestamp::parse(written), Ok(instant));
        }
    }
}
