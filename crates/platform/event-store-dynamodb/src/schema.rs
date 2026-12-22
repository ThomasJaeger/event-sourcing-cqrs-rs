//! The table's rows, as C#'s `DynamoDbSchema` names them, and the transaction an append writes.

use std::collections::HashMap;

use aws_sdk_dynamodb::types::AttributeValue;
use uuid::Uuid;

/// A row, or the attributes of one.
pub(crate) type Item = HashMap<String, AttributeValue>;

pub(crate) const PARTITION_KEY: &str = "pk";
pub(crate) const SORT_KEY: &str = "sk";

/// The partition of the one row that holds the last global position given out. No stream id starts
/// with a dollar sign, so no reserved partition can be a stream's.
pub(crate) const COUNTER: &str = "$counter";
pub(crate) const COUNTER_VALUE: &str = "current";
/// The position of the last aggregate event, which only an aggregate's append moves.
pub(crate) const LAST_AGGREGATE: &str = "last_aggregate";

/// The partition of the global log, its sort key the position.
pub(crate) const LOG: &str = "$log";
/// When a log row was written, in Unix milliseconds by the writer's clock.
pub(crate) const ENQUEUED_UTC: &str = "enqueued_utc";

pub(crate) const STREAM_ID: &str = "stream_id";
pub(crate) const VERSION: &str = "version";
pub(crate) const EVENT_ID: &str = "event_id";
pub(crate) const EVENT_TYPE: &str = "event_type";
pub(crate) const EVENT_VERSION: &str = "event_version";
pub(crate) const PAYLOAD: &str = "payload";
pub(crate) const METADATA: &str = "metadata";
pub(crate) const OCCURRED_UTC: &str = "occurred_utc";
pub(crate) const POSITION: &str = "position";
pub(crate) const TYPE_NAME: &str = "type_name";
pub(crate) const TENANT: &str = "tenant";

/// How a process manager's stream id starts.
pub(crate) const PROCESS_MANAGER_PREFIX: &str = "pm-";

/// The most items one transaction takes.
pub(crate) const TRANSACTION_ITEMS: usize = 100;

/// The items an append of `events` events writes: the counter, then for each event its stream's
/// row, the log's row and its id's row.
pub(crate) const fn items_for(events: usize) -> usize {
    1 + 3 * events
}

/// What the item at one index of an append's transaction is. DynamoDB answers a cancelled
/// transaction with one reason per item and no name for any, so the order is what gives a reason
/// its meaning: the counter, every stream row, every log row, every id row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ItemRole {
    Counter,
    StreamRow,
    LogRow,
    EventIdRow,
}

pub(crate) fn item_role(index: usize, events: usize) -> ItemRole {
    if index == 0 {
        ItemRole::Counter
    } else if index <= events {
        ItemRole::StreamRow
    } else if index <= 2 * events {
        ItemRole::LogRow
    } else {
        ItemRole::EventIdRow
    }
}

pub(crate) fn text(value: impl Into<String>) -> AttributeValue {
    AttributeValue::S(value.into())
}

pub(crate) fn number(value: impl ToString) -> AttributeValue {
    AttributeValue::N(value.to_string())
}

pub(crate) fn key(partition: &str, sort: i64) -> Item {
    Item::from([
        (PARTITION_KEY.to_owned(), text(partition)),
        (SORT_KEY.to_owned(), number(sort)),
    ])
}

/// The key of the row that keeps an event id from being used twice.
pub(crate) fn event_id_key(event_id: Uuid) -> Item {
    key(&format!("$eid#{event_id}"), 0)
}

/// A whole number under `name`, when there is one.
pub(crate) fn whole(item: &Item, name: &str) -> Option<i64> {
    item.get(name)?.as_n().ok()?.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_transaction_holds_the_counter_then_the_streams_then_the_log_then_the_ids() {
        use ItemRole::{Counter, EventIdRow, LogRow, StreamRow};
        let roles: Vec<_> = (0..items_for(2)).map(|index| item_role(index, 2)).collect();
        assert_eq!(
            roles,
            [
                Counter, StreamRow, StreamRow, LogRow, LogRow, EventIdRow, EventIdRow
            ]
        );
        // The most events one transaction takes.
        assert_eq!(items_for(33), TRANSACTION_ITEMS);
    }
}
