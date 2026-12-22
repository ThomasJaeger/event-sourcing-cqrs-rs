//! The dispatch that delivers the log to the host's bus: C#'s `DynamoDbStreamDispatchService`.
//!
//! The table's stream only wakes it. A stream orders its records within a shard and not across
//! shards, and one append writes under several keys, so what a record says is never read. Each
//! wake reads the log from the checkpoint, in position order. Pattern from Chapter 8.

use std::collections::{BTreeMap, BTreeSet};
use std::convert::Infallible;
use std::time::Duration;

use aws_sdk_dynamodb::error::SdkError;
use aws_sdk_dynamodbstreams::types::{ShardIteratorType, StreamStatus};
use kernel::{BoxError, DispatchCheckpoint, EventBus, EventStore, ReadError, RelayedEvent};
use tokio::time::Instant;

use crate::connection::{DynamoDbConnection, DynamoDbError, failed};
use crate::store::DynamoDbEventStore;

/// The name C# keeps the dispatch's checkpoint under, beside the projections' own.
pub const DISPATCH_CHECKPOINT: &str = "dynamodb-stream-dispatch";

/// How long a quiet stream is left before it is asked again. Asking costs one request per shard
/// and no read of the table. C#'s.
const QUIET: Duration = Duration::from_millis(250);

/// How often the stream's shards are listed again, to find the ones a split made. C#'s.
const RELIST: Duration = Duration::from_secs(30);

/// The most events one read of the log takes.
const BATCH: u32 = 500;

/// Why a dispatch ended.
#[derive(Debug, thiserror::Error)]
pub enum DynamoDbDispatchError {
    #[error("the dispatch's checkpoint could not be read")]
    ReadCheckpoint(#[source] BoxError),
    #[error("the table's stream could not be followed")]
    Stream(#[source] DynamoDbError),
    #[error("the log could not be read")]
    Read(#[from] ReadError),
    #[error("the event at position {position} was refused")]
    Refused {
        position: i64,
        #[source]
        source: BoxError,
    },
    #[error("position {position} could not be recorded")]
    Checkpoint {
        position: i64,
        #[source]
        source: BoxError,
    },
}

/// Delivers every aggregate event to a bus in log order, from where its checkpoint stands.
#[derive(Clone, Debug)]
pub struct DynamoDbDispatch<C> {
    connection: DynamoDbConnection,
    store: DynamoDbEventStore,
    checkpoint: C,
}

impl<C: DispatchCheckpoint> DynamoDbDispatch<C> {
    pub fn new(connection: DynamoDbConnection, checkpoint: C) -> Self {
        Self {
            store: DynamoDbEventStore::new(connection.clone()),
            connection,
            checkpoint,
        }
    }

    /// Follows the stream until something fails. The caller waits a little and runs it again, and
    /// it goes on after the checkpoint: an event delivered but not recorded is delivered again,
    /// and one the bus refuses holds back every later one.
    ///
    /// A stream that cannot be followed ends it too, but only once the log is delivered, so a host
    /// whose stream is down still delivers with every run.
    pub async fn run(&self, bus: &impl EventBus) -> Result<Infallible, DynamoDbDispatchError> {
        // The stream first and the log after, so nothing falls between the two: what is stored
        // while the log is read wakes the loop below.
        let mut shards = match Shards::of_the_table(&self.connection).await {
            Ok(shards) => shards,
            Err(error) => {
                self.deliver_the_log(bus).await?;
                return Err(DynamoDbDispatchError::Stream(error));
            }
        };
        self.deliver_the_log(bus).await?;
        let mut listed = Instant::now();
        loop {
            // A shard is read from its latest record on, so one that was just found may already
            // have passed over something, and only the log shows what.
            let mut found = false;
            if shards.changed || listed.elapsed() >= RELIST {
                found = shards
                    .list(&self.connection)
                    .await
                    .map_err(DynamoDbDispatchError::Stream)?;
                listed = Instant::now();
            }
            let woken = shards
                .read(&self.connection)
                .await
                .map_err(DynamoDbDispatchError::Stream)?;
            if woken || found {
                self.deliver_the_log(bus).await?;
            } else {
                tokio::time::sleep(QUIET).await;
            }
        }
    }

    /// Delivers from the checkpoint until a read finds nothing, since more may be stored while a
    /// batch is delivered.
    async fn deliver_the_log(&self, bus: &impl EventBus) -> Result<(), DynamoDbDispatchError> {
        loop {
            let after = self
                .checkpoint
                .position()
                .await
                .map_err(DynamoDbDispatchError::ReadCheckpoint)?;
            let batch = self.store.read_all(after, BATCH).await?;
            if batch.is_empty() {
                return Ok(());
            }
            for event in batch {
                let position = event.global_position;
                bus.publish(&RelayedEvent::from(event))
                    .await
                    .map_err(|source| DynamoDbDispatchError::Refused { position, source })?;
                self.checkpoint
                    .delivered(position)
                    .await
                    .map_err(|source| DynamoDbDispatchError::Checkpoint { position, source })?;
            }
        }
    }
}

/// The shards of the table's stream, and where in each the next read starts.
///
/// None of it is ever stored. A shard lives a few hours and its records a day, and a position in
/// the log lives as long as its event.
struct Shards {
    stream: String,
    /// The iterator to read each open shard with.
    open: BTreeMap<String, String>,
    /// The shards read to their end.
    ended: BTreeSet<String>,
    /// A shard ended or its iterator ran out, so the list is out of date.
    changed: bool,
}

const FOLLOWING: &str = "follow the table's stream";

impl Shards {
    async fn of_the_table(connection: &DynamoDbConnection) -> Result<Self, DynamoDbError> {
        let mut shards = Self {
            stream: enabled_stream(connection).await?,
            open: BTreeMap::new(),
            ended: BTreeSet::new(),
            changed: false,
        };
        shards.list(connection).await?;
        Ok(shards)
    }

    /// Starts reading every shard not read yet, from its latest record on. True when there was one.
    async fn list(&mut self, connection: &DynamoDbConnection) -> Result<bool, DynamoDbError> {
        let mut listed = BTreeSet::new();
        let mut after = None;
        loop {
            let describing = connection
                .streams
                .describe_stream()
                .stream_arn(&self.stream)
                .set_exclusive_start_shard_id(after)
                .send();
            let page = Box::pin(describing)
                .await
                .map_err(failed(FOLLOWING))?
                .stream_description
                .unwrap_or_else(|| {
                    aws_sdk_dynamodbstreams::types::StreamDescription::builder().build()
                });
            listed.extend(
                page.shards()
                    .iter()
                    .filter_map(|shard| shard.shard_id().map(str::to_owned)),
            );
            after = page.last_evaluated_shard_id;
            if after.is_none() {
                break;
            }
        }
        self.ended.retain(|shard| listed.contains(shard));
        self.changed = false;
        let mut found = false;
        for shard in listed {
            if self.open.contains_key(&shard) || self.ended.contains(&shard) {
                continue;
            }
            let starting = connection
                .streams
                .get_shard_iterator()
                .stream_arn(&self.stream)
                .shard_id(&shard)
                .shard_iterator_type(ShardIteratorType::Latest)
                .send();
            let started = Box::pin(starting).await.map_err(failed(FOLLOWING))?;
            if let Some(iterator) = started.shard_iterator {
                self.open.insert(shard, iterator);
                found = true;
            }
        }
        if self.open.is_empty() {
            return Err(DynamoDbError::NoShards {
                table: connection.table_name().to_owned(),
            });
        }
        Ok(found)
    }

    /// Reads each open shard once. True when any of them held a record.
    async fn read(&mut self, connection: &DynamoDbConnection) -> Result<bool, DynamoDbError> {
        let mut woken = false;
        for (shard, iterator) in std::mem::take(&mut self.open) {
            let reading = connection
                .streams
                .get_records()
                .shard_iterator(iterator)
                .send();
            let page = match Box::pin(reading).await {
                Ok(page) => page,
                // Fifteen minutes passed between two reads. The shard is started again.
                Err(SdkError::ServiceError(refusal))
                    if refusal.err().is_expired_iterator_exception() =>
                {
                    self.changed = true;
                    continue;
                }
                Err(error) => return Err(failed(FOLLOWING)(error)),
            };
            woken |= !page.records().is_empty();
            match page.next_shard_iterator {
                Some(next) => {
                    self.open.insert(shard, next);
                }
                None => {
                    self.ended.insert(shard);
                    self.changed = true;
                }
            }
        }
        Ok(woken)
    }
}

/// The table's enabled stream. A table whose stream was turned off and on again lists the old one
/// too.
async fn enabled_stream(connection: &DynamoDbConnection) -> Result<String, DynamoDbError> {
    let mut after = None;
    loop {
        let listing = connection
            .streams
            .list_streams()
            .table_name(connection.table_name())
            .set_exclusive_start_stream_arn(after)
            .send();
        let page = Box::pin(listing).await.map_err(failed(FOLLOWING))?;
        for stream in page
            .streams()
            .iter()
            .filter_map(|stream| stream.stream_arn())
        {
            let describing = connection
                .streams
                .describe_stream()
                .stream_arn(stream)
                .send();
            let described = Box::pin(describing).await.map_err(failed(FOLLOWING))?;
            if described
                .stream_description()
                .and_then(|description| description.stream_status())
                .is_some_and(|status| *status == StreamStatus::Enabled)
            {
                return Ok(stream.to_owned());
            }
        }
        after = page.last_evaluated_stream_arn;
        if after.is_none() {
            return Err(DynamoDbError::NoStream {
                table: connection.table_name().to_owned(),
            });
        }
    }
}
