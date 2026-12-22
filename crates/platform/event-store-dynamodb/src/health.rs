//! What `workers --status` reads of the dispatch: C#'s `DynamoDbDispatchHealthReader`.

use chrono::DateTime;
use kernel::{DispatchHealth, Timestamp};

use crate::connection::{DynamoDbConnection, DynamoDbError, failed};
use crate::schema::{
    COUNTER_VALUE, ENQUEUED_UTC, LAST_AGGREGATE, LOG, PARTITION_KEY, PROCESS_MANAGER_PREFIX,
    SORT_KEY, STREAM_ID, number, text, whole,
};
use crate::store::read_counter;

/// The most log rows one check looks through for the first aggregate event: four pages of 64.
const ROWS_A_PAGE: i32 = 64;
const PAGES: u32 = 4;

/// Reads what the dispatch has left to deliver after `position`, its checkpoint. `last_success` is
/// the checkpoint's own. A check that looks through 256 workflow events without meeting an
/// aggregate's, or that meets a row without the time it was written, says it is incomplete.
pub async fn dispatch_health(
    connection: &DynamoDbConnection,
    position: i64,
    last_success: Option<Timestamp>,
) -> Result<DispatchHealth, DynamoDbError> {
    let mut health = DispatchHealth {
        source: "DynamoDB stream",
        pending_position: None,
        pending_since: None,
        last_success,
        quarantined: None,
        attempts: None,
        retry_at: None,
        incomplete: false,
    };
    let counter = read_counter(connection).await?;
    let head = whole(&counter, COUNTER_VALUE).ok_or_else(|| DynamoDbError::CounterMalformed {
        table: connection.table_name().to_owned(),
    })?;
    let last_aggregate = whole(&counter, LAST_AGGREGATE);
    if position >= head || last_aggregate.is_some_and(|last| position >= last) {
        return Ok(health);
    }

    let mut from = None;
    for _ in 0..PAGES {
        let reading = connection
            .table
            .query()
            .table_name(connection.table_name())
            .key_condition_expression(format!(
                "{PARTITION_KEY} = :log AND {SORT_KEY} BETWEEN :first AND :last"
            ))
            .filter_expression(format!("NOT begins_with({STREAM_ID}, :prefix)"))
            .projection_expression(format!("{SORT_KEY}, {ENQUEUED_UTC}"))
            .expression_attribute_values(":log", text(LOG))
            .expression_attribute_values(":prefix", text(PROCESS_MANAGER_PREFIX))
            .expression_attribute_values(":first", number(position + 1))
            .expression_attribute_values(":last", number(head))
            .consistent_read(true)
            .limit(ROWS_A_PAGE)
            .set_exclusive_start_key(from)
            .send();
        let page = Box::pin(reading).await.map_err(failed("read the log"))?;
        if let Some(first) = page.items().first() {
            health.pending_position = whole(first, SORT_KEY);
            health.pending_since = whole(first, ENQUEUED_UTC)
                .and_then(DateTime::from_timestamp_millis)
                .map(Timestamp::from_datetime);
            health.incomplete = health.pending_since.is_none();
            return Ok(health);
        }
        from = page.last_evaluated_key.filter(|key| !key.is_empty());
        if from.is_none() {
            return Ok(health);
        }
    }
    health.incomplete = true;
    Ok(health)
}
