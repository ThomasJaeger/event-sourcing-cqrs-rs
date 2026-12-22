//! The event store over one table: C#'s `DynamoDbEventStore`. Pattern from Chapter 8.

use std::collections::HashSet;
use std::time::Duration;

use aws_sdk_dynamodb::error::SdkError;
use aws_sdk_dynamodb::operation::transact_write_items::TransactWriteItemsError;
use aws_sdk_dynamodb::types::{Put, TransactWriteItem, Update};
use kernel::{
    AppendError, Clock as _, EventStore, NewEvent, ReadError, RecordedEvent, StreamId,
    StreamWindow, SystemClock, retry::jitter, validate_append, validate_process_manager_append,
};

use crate::cancellation::{Verdict, verdict};
use crate::connection::{DynamoDbConnection, DynamoDbError, failed, refused};
use crate::record::{attributes, recorded};
use crate::schema::{
    COUNTER, COUNTER_VALUE, ENQUEUED_UTC, Item, LAST_AGGREGATE, LOG, PARTITION_KEY,
    PROCESS_MANAGER_PREFIX, SORT_KEY, STREAM_ID, TRANSACTION_ITEMS, event_id_key, items_for, key,
    number, text, whole,
};

/// How often an append draws a position before it gives up, as C#'s.
const APPEND_ATTEMPTS: u32 = 256;

/// How often a read that skips a version or a position is made again, about a second and a half in
/// all. After that a stream is as it reads, and what loads it refuses the gap, as on every store. A
/// log read says itself which position is missing, since what follows it keeps a checkpoint.
const REREADS: u32 = 64;

/// The first wait between attempts at most, which doubles up to [`LONGEST_WAIT`]. C#'s.
const SHORTEST_WAIT: Duration = Duration::from_millis(2);
const LONGEST_WAIT: Duration = Duration::from_millis(50);

#[derive(Clone, Debug)]
pub struct DynamoDbEventStore {
    connection: DynamoDbConnection,
}

impl DynamoDbEventStore {
    pub fn new(connection: DynamoDbConnection) -> Self {
        Self { connection }
    }
}

impl EventStore for DynamoDbEventStore {
    async fn append(
        &self,
        stream: &StreamId,
        expected_version: u32,
        events: &[NewEvent],
    ) -> Result<(), AppendError> {
        validate_append(stream, expected_version, events)?;
        self.append_rows(stream, expected_version, events).await
    }

    async fn read_stream(
        &self,
        stream: &StreamId,
        after_version: u32,
    ) -> Result<Vec<RecordedEvent>, ReadError> {
        self.read_rows(stream, after_version).await
    }

    async fn read_stream_window(
        &self,
        stream: &StreamId,
        max_count: u32,
    ) -> Result<StreamWindow, ReadError> {
        let window = max_count as usize;
        // From whatever row is first, as the relational stores read it: a row below version one is
        // no append's, and a history that starts there is a broken one, not an empty one.
        let mut rows = self
            .stream_rows(stream, i64::MIN, 1, window.saturating_add(1))
            .await?;
        let has_more = rows.len() > window;
        rows.truncate(window);
        Ok(StreamWindow {
            events: rows.iter().map(recorded).collect::<Result<_, _>>()?,
            has_more,
        })
    }

    async fn read_all(
        &self,
        after_position: i64,
        max_count: u32,
    ) -> Result<Vec<RecordedEvent>, ReadError> {
        self.read_log(after_position, max_count as usize).await
    }

    // The same rows as an aggregate's append. The log holds them, which keeps its positions
    // without gaps, and every reader of the log passes them over.
    async fn append_process_manager_events(
        &self,
        stream: &StreamId,
        expected_version: u32,
        events: &[NewEvent],
    ) -> Result<(), AppendError> {
        validate_process_manager_append(stream, expected_version, events)?;
        self.append_rows(stream, expected_version, events).await
    }

    async fn read_process_manager_stream(
        &self,
        stream: &StreamId,
        after_version: u32,
    ) -> Result<Vec<RecordedEvent>, ReadError> {
        if !stream.is_process_manager() {
            return Err(ReadError::NotAProcessManagerStream {
                stream: stream.clone(),
            });
        }
        self.read_rows(stream, after_version).await
    }
}

/// How one attempt at an append's transaction ended.
enum Attempt {
    Stored,
    Cancelled(Verdict),
}

// Appending.
impl DynamoDbEventStore {
    async fn append_rows(
        &self,
        stream: &StreamId,
        expected_version: u32,
        events: &[NewEvent],
    ) -> Result<(), AppendError> {
        if events.is_empty() {
            return Ok(());
        }
        // One transaction may not name a key twice, and DynamoDB would refuse the whole of it
        // without saying which.
        let mut ids = HashSet::new();
        if !events.iter().all(|event| ids.insert(event.event_id)) {
            return Err(AppendError::DuplicateEventId {
                stream: stream.clone(),
            });
        }
        let items = items_for(events.len());
        if items > TRANSACTION_ITEMS {
            return Err(append_failed(DynamoDbError::AppendTooLarge {
                events: events.len(),
                items,
            }));
        }
        let conflict = || AppendError::Concurrency {
            stream: stream.clone(),
            expected_version,
        };
        // The conditions on the new rows refuse a stream that has moved past the expected version.
        // Only a read finds one that never reached it.
        if expected_version > 0
            && !self
                .holds(stream, expected_version)
                .await
                .map_err(append_failed)?
        {
            return Err(conflict());
        }
        for attempt in 1..=APPEND_ATTEMPTS {
            let counter = self.counter().await.map_err(append_failed)?;
            match self
                .write(counter, stream, events)
                .await
                .map_err(append_failed)?
            {
                Attempt::Stored => return Ok(()),
                Attempt::Cancelled(Verdict::VersionConflict) => return Err(conflict()),
                Attempt::Cancelled(Verdict::DuplicateEventId) => {
                    return Err(AppendError::DuplicateEventId {
                        stream: stream.clone(),
                    });
                }
                // Another writer took the position this one drew.
                Attempt::Cancelled(_) => tokio::time::sleep(wait_after(attempt)).await,
            }
        }
        Err(append_failed(DynamoDbError::Contention {
            attempts: APPEND_ATTEMPTS,
        }))
    }

    async fn holds(&self, stream: &StreamId, version: u32) -> Result<bool, DynamoDbError> {
        let read = self
            .connection
            .table
            .get_item()
            .table_name(self.connection.table_name())
            .set_key(Some(key(stream.as_str(), version.into())))
            .projection_expression(SORT_KEY)
            .consistent_read(true)
            .send();
        // The SDK's futures are large, and every async function above this one would hold them
        // too, so each is boxed (ADR 0016).
        let row = Box::pin(read).await.map_err(failed("read a stream"))?;
        Ok(row.item.is_some())
    }

    /// The last position given out.
    async fn counter(&self) -> Result<i64, DynamoDbError> {
        let row = read_counter(&self.connection).await?;
        whole(&row, COUNTER_VALUE).ok_or_else(|| DynamoDbError::CounterMalformed {
            table: self.connection.table_name().to_owned(),
        })
    }

    /// Tries to store a batch at the positions after `counter`, all of it or none.
    async fn write(
        &self,
        counter: i64,
        stream: &StreamId,
        events: &[NewEvent],
    ) -> Result<Attempt, DynamoDbError> {
        let items = self.transaction(counter, stream, events)?;
        // The SDK signs a token into the request, so an attempt it makes again after a lost answer
        // is stored once.
        let writing = self
            .connection
            .table
            .transact_write_items()
            .set_transact_items(Some(items))
            .send();
        let error = match Box::pin(writing).await {
            Ok(_) => return Ok(Attempt::Stored),
            Err(error) => error,
        };
        if let SdkError::ServiceError(refusal) = &error
            && let TransactWriteItemsError::TransactionCanceledException(cancelled) = refusal.err()
        {
            let reasons = cancelled.cancellation_reasons();
            let codes = reasons.iter().map(|reason| reason.code());
            return match verdict(codes, events.len()) {
                // The reason that decided it says more than the cancellation.
                Verdict::Refused => Err(reasons
                    .iter()
                    .find(|reason| {
                        !matches!(
                            reason.code(),
                            None | Some("None" | "TransactionConflict" | "ConditionalCheckFailed")
                        )
                    })
                    .map_or_else(
                        || refused(APPENDING, refusal.err()),
                        |reason| DynamoDbError::Refused {
                            operation: APPENDING,
                            code: reason.code().unwrap_or_default().to_owned(),
                            message: reason.message().unwrap_or("no message").to_owned(),
                        },
                    )),
                verdict => Ok(Attempt::Cancelled(verdict)),
            };
        }
        Err(failed(APPENDING)(error))
    }

    /// The append's items, in the order [`crate::schema::item_role`] reads them back in.
    fn transaction(
        &self,
        counter: i64,
        stream: &StreamId,
        events: &[NewEvent],
    ) -> Result<Vec<TransactWriteItem>, DynamoDbError> {
        let now = number(SystemClock.now().as_datetime().timestamp_millis());
        let (mut streams, mut log, mut ids) = (Vec::new(), Vec::new(), Vec::new());
        let mut position = counter;
        for event in events {
            position = position
                .checked_add(1)
                .ok_or_else(|| DynamoDbError::CounterMalformed {
                    table: self.connection.table_name().to_owned(),
                })?;
            let attributes = attributes(event, position)?;
            let mut stream_row = key(stream.as_str(), event.stream_version.into());
            stream_row.extend(attributes.clone());
            streams.push(self.new_row(stream_row)?);
            let mut log_row = key(LOG, position);
            log_row.insert(ENQUEUED_UTC.to_owned(), now.clone());
            log_row.extend(attributes);
            log.push(self.new_row(log_row)?);
            ids.push(self.new_row(event_id_key(event.event_id))?);
        }
        let mut items = Vec::with_capacity(items_for(events.len()));
        items.push(self.counter_moved(counter, position, stream.is_process_manager())?);
        items.extend(streams);
        items.extend(log);
        items.extend(ids);
        Ok(items)
    }

    /// Moves the counter on, if it still stands where it was read.
    fn counter_moved(
        &self,
        from: i64,
        to: i64,
        process_manager: bool,
    ) -> Result<TransactWriteItem, DynamoDbError> {
        // The status report learns from the second that nothing but workflow events is ahead.
        let moved = if process_manager {
            "SET #c = :next".to_owned()
        } else {
            format!("SET #c = :next, {LAST_AGGREGATE} = :next")
        };
        let update = Update::builder()
            .table_name(self.connection.table_name())
            .set_key(Some(key(COUNTER, 0)))
            .update_expression(moved)
            .condition_expression("#c = :current")
            // `current` is one of DynamoDB's reserved words.
            .expression_attribute_names("#c", COUNTER_VALUE)
            .expression_attribute_values(":current", number(from))
            .expression_attribute_values(":next", number(to))
            .build()
            .map_err(incomplete)?;
        Ok(TransactWriteItem::builder().update(update).build())
    }

    /// Writes a row whose key no row has.
    fn new_row(&self, row: Item) -> Result<TransactWriteItem, DynamoDbError> {
        let put = Put::builder()
            .table_name(self.connection.table_name())
            .set_item(Some(row))
            .condition_expression(format!("attribute_not_exists({PARTITION_KEY})"))
            .build()
            .map_err(incomplete)?;
        Ok(TransactWriteItem::builder().put(put).build())
    }
}

const APPENDING: &str = "append events";

// Reading.
//
// A transaction's rows do not all appear at one instant. DynamoDB isolates a transaction from
// another transaction and from the read of one item, and a query that runs while an append commits
// may meet some of its rows and not yet others (ADR 0016). An append gives out versions and
// positions without a gap, so a gap in what a query answers is an append still settling, and the
// read is made again.
impl DynamoDbEventStore {
    async fn read_rows(
        &self,
        stream: &StreamId,
        after_version: u32,
    ) -> Result<Vec<RecordedEvent>, ReadError> {
        let after = i64::from(after_version);
        self.stream_rows(stream, after, after + 1, usize::MAX)
            .await?
            .iter()
            .map(recorded)
            .collect()
    }

    /// The first `count` rows of a stream past the sort key `after`, whose versions should run on
    /// from `first_version`.
    async fn stream_rows(
        &self,
        stream: &StreamId,
        after: i64,
        first_version: i64,
        count: usize,
    ) -> Result<Vec<Item>, ReadError> {
        let mut reread = 0;
        loop {
            let mut rows = Vec::new();
            let mut reached = after;
            loop {
                let page = self
                    .page(stream.as_str(), reached, count.saturating_sub(rows.len()))
                    .await
                    .map_err(read_failed)?;
                reached = page.rows.last().and_then(sort_key).unwrap_or(reached);
                rows.extend(page.rows);
                if !page.more || rows.len() >= count {
                    break;
                }
            }
            let whole = (first_version..)
                .zip(&rows)
                .all(|(version, row)| sort_key(row) == Some(version));
            if whole || reread == REREADS {
                return Ok(rows);
            }
            reread += 1;
            tokio::time::sleep(wait_after(reread)).await;
        }
    }

    async fn read_log(
        &self,
        after_position: i64,
        max_count: usize,
    ) -> Result<Vec<RecordedEvent>, ReadError> {
        let mut events = Vec::new();
        let mut reached = after_position.max(0);
        let mut reread = 0;
        while events.len() < max_count {
            let page = self
                .page(LOG, reached, max_count - events.len())
                .await
                .map_err(read_failed)?;
            let before = reached;
            let mut gap = false;
            for row in &page.rows {
                if sort_key(row) != Some(reached + 1) {
                    gap = true;
                    break;
                }
                reached += 1;
                if !of_a_process_manager(row) {
                    events.push(recorded(row)?);
                }
            }
            if gap {
                reread = if reached > before { 1 } else { reread + 1 };
                if reread > REREADS {
                    // What stands before the gap is whole. The next read starts on the gap and
                    // reports it.
                    if !events.is_empty() {
                        break;
                    }
                    return Err(read_failed(DynamoDbError::LogGap {
                        position: reached + 1,
                    }));
                }
                tokio::time::sleep(wait_after(reread)).await;
            } else if !page.more {
                break;
            }
        }
        Ok(events)
    }

    /// The rows of a partition after a sort key, in its order: at most `count`, and as many as
    /// DynamoDB answers at once, a megabyte.
    async fn page(&self, partition: &str, after: i64, count: usize) -> Result<Page, DynamoDbError> {
        let read = self
            .connection
            .table
            .query()
            .table_name(self.connection.table_name())
            .key_condition_expression(format!("{PARTITION_KEY} = :pk AND {SORT_KEY} > :after"))
            .expression_attribute_values(":pk", text(partition))
            .expression_attribute_values(":after", number(after))
            .limit(i32::try_from(count).unwrap_or(i32::MAX))
            .consistent_read(true)
            .send();
        let page = Box::pin(read).await.map_err(failed("query the table"))?;
        Ok(Page {
            more: page.last_evaluated_key.is_some_and(|key| !key.is_empty()),
            rows: page.items.unwrap_or_default(),
        })
    }
}

struct Page {
    rows: Vec<Item>,
    more: bool,
}

fn sort_key(row: &Item) -> Option<i64> {
    whole(row, SORT_KEY)
}

fn of_a_process_manager(row: &Item) -> bool {
    row.get(STREAM_ID)
        .and_then(|stream| stream.as_s().ok())
        .is_some_and(|stream| stream.starts_with(PROCESS_MANAGER_PREFIX))
}

/// The counter's row.
pub(crate) async fn read_counter(connection: &DynamoDbConnection) -> Result<Item, DynamoDbError> {
    let read = connection
        .table
        .get_item()
        .table_name(connection.table_name())
        .set_key(Some(key(COUNTER, 0)))
        .consistent_read(true)
        .send();
    Box::pin(read)
        .await
        .map_err(failed("read the position counter"))?
        .item
        .ok_or_else(|| DynamoDbError::CounterMissing {
            table: connection.table_name().to_owned(),
        })
}

/// A random part of a wait that doubles with each attempt, so writers that met once do not meet
/// again.
fn wait_after(attempt: u32) -> Duration {
    let doublings = attempt.saturating_sub(1).min(16);
    LONGEST_WAIT
        .min(SHORTEST_WAIT * 2_u32.pow(doublings))
        .mul_f64(jitter())
}

/// A request this adapter built without a part DynamoDB requires. None of its own can be.
pub(crate) fn incomplete(error: aws_sdk_dynamodb::error::BuildError) -> DynamoDbError {
    DynamoDbError::Unanswered {
        operation: "build a request",
        reason: error.to_string(),
    }
}

fn append_failed(error: DynamoDbError) -> AppendError {
    AppendError::Storage(Box::new(error))
}

fn read_failed(error: DynamoDbError) -> ReadError {
    ReadError::Storage(Box::new(error))
}
