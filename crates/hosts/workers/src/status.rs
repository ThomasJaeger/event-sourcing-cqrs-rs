//! `workers --status`: what C#'s `Workers --status` reports on every provider (ADR 0013).
//!
//! The check reads the outbox, the delay queue and every checkpoint, and on KurrentDB and DynamoDB
//! the log past the dispatch's own checkpoint in the outbox's place. It changes nothing: it claims
//! no row, takes no lock and migrates nothing, so it runs beside a worker or with none.
//! Its report is one line of JSON, member for member what System.Text.Json writes for C#'s
//! `WorkerHealth` with its web options. Pattern from Chapter 17.

use std::fmt;
use std::future::Future;
use std::time::Duration;

use event_store_dynamodb::{DynamoDbConnection, DynamoDbError};
use event_store_kurrent::{KurrentConnection, KurrentError};
use event_store_sqlserver::{PoolError, Session, SqlServerPool};
use hosting::EventStoreDatabase;
use kernel::{BoxError, Clock, DispatchHealth, ScheduleHealth, Timestamp};
use projection_postgres::{ConsumerProgress, consumer_progress};
use serde::{Serialize, Serializer};
use sqlx::Connection as _;
use sqlx::postgres::PgConnection;

use crate::Config;

/// How long a check may take, connecting included, as C#'s.
pub const STATUS_TIMEOUT: Duration = Duration::from_secs(30);

/// The exit code of a check that finds the worker needs attention, as C#'s.
pub const NEEDS_ATTENTION: u8 = 2;

/// The exit code of a check that could not tell how far behind the dispatch is, as C#'s.
pub const INCOMPLETE: u8 = 3;

/// A .NET `TimeSpan` tick, the unit an age is counted in.
const TICKS_PER_SECOND: i64 = 10_000_000;

/// How long work may wait before the worker needs attention. C#'s `WorkerHealthPolicy`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AlertAfter {
    seconds: i32,
}

impl AlertAfter {
    /// C#'s threshold when the setting is not set: a minute.
    pub const DEFAULT: Self = Self { seconds: 60 };

    /// Reads the setting as C# reads it, `int.TryParse` with `NumberStyles.None`: ASCII digits
    /// alone, so no sign, space or separator, naming a whole number of seconds from 1 to
    /// `int.MaxValue`. Leading zeros are allowed.
    pub fn parse(text: &str) -> Option<Self> {
        if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
            return None;
        }
        text.parse::<i32>()
            .ok()
            .filter(|&seconds| seconds > 0)
            .map(|seconds| Self { seconds })
    }

    fn span(self) -> Span {
        Span(i64::from(self.seconds) * TICKS_PER_SECOND)
    }
}

/// Why a check gave no report.
#[derive(Debug, thiserror::Error)]
pub enum StatusError {
    #[error("could not connect to PostgreSQL")]
    Connect(#[source] sqlx::Error),
    #[error("could not connect to SQL Server")]
    ConnectSqlServer(#[source] PoolError),
    #[error("the KurrentDB connection could not be made")]
    Kurrent(#[source] KurrentError),
    #[error("the checkpoints could not be read")]
    Consumers(#[source] sqlx::Error),
    #[error("the outbox could not be read")]
    Dispatch(#[source] BoxError),
    #[error("the KurrentDB log could not be read")]
    KurrentLog(#[source] KurrentError),
    #[error("the DynamoDB log could not be read")]
    DynamoDbLog(#[source] DynamoDbError),
    #[error("the delay queue could not be read")]
    Schedule(#[source] BoxError),
    #[error("the check did not finish within {} seconds", STATUS_TIMEOUT.as_secs())]
    TimedOut,
    #[error("the check was interrupted")]
    Interrupted,
}

/// What a check found. C#'s `WorkerHealth`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkerHealth {
    observed: Timestamp,
    alert_after: AlertAfter,
    dispatch: DispatchHealth,
    scheduled: ScheduleHealth,
    consumers: Vec<ConsumerProgress>,
}

/// The state a report names. `Unknown` is for a check that could not establish how long the next
/// event has waited, which only DynamoDB's can end in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Status {
    Idle,
    Processing,
    Attention,
    Unknown,
}

/// Where the events waiting to be delivered and the delay queue are read.
#[derive(Debug)]
pub enum Lanes<'a> {
    /// On the connection that reads the checkpoints.
    Postgres,
    /// On a SQL Server session.
    SqlServer(&'a mut Session),
    /// The events in KurrentDB, and the delay queue on the connection that reads the checkpoints.
    Kurrent(&'a KurrentConnection),
    /// The events in DynamoDB, and the delay queue on the connection that reads the checkpoints.
    DynamoDb(&'a DynamoDbConnection),
}

/// Checks the databases `config` names and answers what it found, or why it found nothing: a
/// connection or read that failed, the timeout, or `interrupt` completing first.
pub async fn check(
    config: &Config,
    clock: impl Clock,
    interrupt: impl Future<Output = ()>,
) -> Result<WorkerHealth, StatusError> {
    let checked = async {
        // One connection, tried once. A pool would try a refused connection again until its own
        // timeout ran out, where C# reports the refusal at once.
        let mut connection = PgConnection::connect_with(config.database().postgres())
            .await
            .map_err(StatusError::Connect)?;
        let alert_after = config.alert_after();
        let health = match config.database().event_store() {
            EventStoreDatabase::Postgres => {
                read(&mut connection, Lanes::Postgres, alert_after, &clock).await
            }
            EventStoreDatabase::SqlServer(settings) => {
                let mut session = SqlServerPool::new(settings.as_ref().clone(), 1)
                    .acquire()
                    .await
                    .map_err(StatusError::ConnectSqlServer)?;
                let lanes = Lanes::SqlServer(&mut session);
                read(&mut connection, lanes, alert_after, &clock).await
            }
            EventStoreDatabase::Kurrent(settings) => {
                let kurrent = KurrentConnection::new(settings.as_ref().clone())
                    .map_err(StatusError::Kurrent)?;
                let lanes = Lanes::Kurrent(&kurrent);
                read(&mut connection, lanes, alert_after, &clock).await
            }
            EventStoreDatabase::DynamoDb(settings) => {
                let dynamodb = DynamoDbConnection::new(settings.as_ref().clone()).await;
                let lanes = Lanes::DynamoDb(&dynamodb);
                read(&mut connection, lanes, alert_after, &clock).await
            }
        };
        // What was read stands whether or not the server hears the goodbye. A server that
        // misses it ends the session when the socket closes.
        connection.close().await.unwrap_or_default();
        health
    };
    tokio::select! {
        () = interrupt => Err(StatusError::Interrupted),
        checked = tokio::time::timeout(STATUS_TIMEOUT, checked) => {
            checked.unwrap_or_else(|_| Err(StatusError::TimedOut))
        }
    }
}

/// Reads the checkpoints, then the events waiting to be delivered, then the delay queue, and takes
/// the observation last, all in C#'s order.
pub async fn read(
    connection: &mut PgConnection,
    lanes: Lanes<'_>,
    alert_after: AlertAfter,
    clock: &impl Clock,
) -> Result<WorkerHealth, StatusError> {
    let consumers = consumer_progress(&mut *connection)
        .await
        .map_err(StatusError::Consumers)?;
    let (dispatch, scheduled) = match lanes {
        Lanes::Postgres => (
            event_store_postgres::dispatch_health(&mut *connection)
                .await
                .map_err(|error| StatusError::Dispatch(error.into()))?,
            event_store_postgres::schedule_health(&mut *connection)
                .await
                .map_err(|error| StatusError::Schedule(error.into()))?,
        ),
        Lanes::SqlServer(session) => (
            event_store_sqlserver::dispatch_health(session.client())
                .await
                .map_err(|error| StatusError::Dispatch(error.into()))?,
            event_store_sqlserver::schedule_health(session.client())
                .await
                .map_err(|error| StatusError::Schedule(error.into()))?,
        ),
        Lanes::Kurrent(kurrent) => {
            let (position, last_success) =
                dispatched(&consumers, event_store_kurrent::DISPATCH_CHECKPOINT);
            (
                event_store_kurrent::dispatch_health(kurrent, position, last_success)
                    .await
                    .map_err(StatusError::KurrentLog)?,
                event_store_postgres::schedule_health(&mut *connection)
                    .await
                    .map_err(|error| StatusError::Schedule(error.into()))?,
            )
        }
        Lanes::DynamoDb(dynamodb) => {
            let (position, last_success) =
                dispatched(&consumers, event_store_dynamodb::DISPATCH_CHECKPOINT);
            (
                event_store_dynamodb::dispatch_health(dynamodb, position, last_success)
                    .await
                    .map_err(StatusError::DynamoDbLog)?,
                event_store_postgres::schedule_health(&mut *connection)
                    .await
                    .map_err(|error| StatusError::Schedule(error.into()))?,
            )
        }
    };
    Ok(WorkerHealth {
        observed: clock.now(),
        alert_after,
        dispatch,
        scheduled,
        consumers,
    })
}

/// How far a dispatch that keeps a checkpoint has delivered, and when it last did, read with the
/// projections' checkpoints. One that never ran has none, and the whole log is ahead of it.
fn dispatched(consumers: &[ConsumerProgress], checkpoint: &str) -> (i64, Option<Timestamp>) {
    consumers
        .iter()
        .find(|consumer| consumer.name == checkpoint)
        .map(|consumer| (consumer.position, consumer.last_success))
        .unwrap_or_default()
}

impl WorkerHealth {
    /// A quarantined row, or work waiting the threshold or longer. An idle worker needs none,
    /// however old its checkpoints are: a quiet log delivers nothing.
    pub fn needs_attention(&self) -> bool {
        let alert_after = self.alert_after.span();
        self.dispatch.quarantined > Some(0)
            || self.scheduled.quarantined > 0
            || self.oldest_dispatch_age() >= Some(alert_after)
            || self.oldest_overdue_age() >= Some(alert_after)
    }

    pub fn status(&self) -> Status {
        if self.needs_attention() {
            Status::Attention
        } else if self.dispatch.incomplete {
            Status::Unknown
        } else if self.dispatch.pending_position.is_some() || self.scheduled.overdue > 0 {
            Status::Processing
        } else {
            Status::Idle
        }
    }

    /// C#'s exit code for the report: 2 when the worker needs attention, 3 when the check could
    /// not tell, and 0 when it needs none.
    pub fn exit_code(&self) -> u8 {
        if self.needs_attention() {
            NEEDS_ATTENTION
        } else if self.dispatch.incomplete {
            INCOMPLETE
        } else {
            0
        }
    }

    /// The report as one line of JSON, the text C# prints for the same observation.
    pub fn to_json(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string(&Report::of(self))
    }

    fn oldest_dispatch_age(&self) -> Option<Span> {
        self.dispatch
            .pending_since
            .map(|since| Span::age(self.observed, since))
    }

    fn oldest_overdue_age(&self) -> Option<Span> {
        self.scheduled
            .oldest_due
            .map(|since| Span::age(self.observed, since))
    }
}

impl fmt::Display for Status {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Idle => "Idle",
            Self::Processing => "Processing",
            Self::Attention => "Attention",
            Self::Unknown => "Unknown",
        })
    }
}

impl Serialize for Status {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

/// A length of time in .NET ticks, written as System.Text.Json writes a `TimeSpan`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Span(i64);

impl Span {
    /// How long `observed` comes after `since`, zero when it does not, as C#'s `Age`. A
    /// `Timestamp` spans ten thousand years at most, which no tick count overflows.
    fn age(observed: Timestamp, since: Timestamp) -> Self {
        if since > observed {
            return Self(0);
        }
        let elapsed = observed.as_datetime() - since.as_datetime();
        Self(
            elapsed
                .num_seconds()
                .saturating_mul(TICKS_PER_SECOND)
                .saturating_add(i64::from(elapsed.subsec_nanos() / 100)),
        )
    }
}

/// The constant ("c") format System.Text.Json writes: `[-][d.]hh:mm:ss[.fffffff]`, the days only
/// when there are any and the seven fraction digits only when they are not all zero.
impl fmt::Display for Span {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let ticks = self.0.unsigned_abs();
        let ticks_per_second = TICKS_PER_SECOND.unsigned_abs();
        let fraction = ticks % ticks_per_second;
        let seconds = ticks / ticks_per_second;
        if self.0 < 0 {
            f.write_str("-")?;
        }
        let days = seconds / 86_400;
        if days > 0 {
            write!(f, "{days}.")?;
        }
        write!(
            f,
            "{:02}:{:02}:{:02}",
            seconds / 3_600 % 24,
            seconds / 60 % 60,
            seconds % 60
        )?;
        if fraction > 0 {
            write!(f, ".{fraction:07}")?;
        }
        Ok(())
    }
}

impl Serialize for Span {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

/// An instant written as System.Text.Json writes a `DateTimeOffset` read from a UTC column:
/// the event wire's text with the offset `+00:00` in place of `Z`.
#[derive(Clone, Copy, Debug)]
struct Offset(Timestamp);

impl fmt::Display for Offset {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}+00:00", self.0.to_string().trim_end_matches('Z'))
    }
}

impl Serialize for Offset {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

/// C#'s `WorkerHealth` as System.Text.Json writes it with `JsonSerializerOptions.Web`: the
/// record's members in declaration order, then its computed ones, each in camel case.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Report<'a> {
    observed_utc: Offset,
    alert_after: Span,
    dispatch: DispatchReport,
    scheduled: ScheduleReport,
    consumers: Vec<ConsumerReport<'a>>,
    oldest_dispatch_age: Option<Span>,
    oldest_overdue_age: Option<Span>,
    needs_attention: bool,
    status: Status,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct DispatchReport {
    source: &'static str,
    pending_position: Option<i64>,
    pending_since_utc: Option<Offset>,
    last_success_utc: Option<Offset>,
    quarantined: Option<i64>,
    attempts: Option<i32>,
    retry_at_utc: Option<Offset>,
    incomplete: bool,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ScheduleReport {
    overdue: i64,
    oldest_due_utc: Option<Offset>,
    quarantined: i64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ConsumerReport<'a> {
    name: &'a str,
    position: i64,
    last_success_utc: Option<Offset>,
}

impl<'a> Report<'a> {
    fn of(health: &'a WorkerHealth) -> Self {
        let dispatch = &health.dispatch;
        let scheduled = &health.scheduled;
        Self {
            observed_utc: Offset(health.observed),
            alert_after: health.alert_after.span(),
            dispatch: DispatchReport {
                source: dispatch.source,
                pending_position: dispatch.pending_position,
                pending_since_utc: dispatch.pending_since.map(Offset),
                last_success_utc: dispatch.last_success.map(Offset),
                quarantined: dispatch.quarantined,
                attempts: dispatch.attempts,
                retry_at_utc: dispatch.retry_at.map(Offset),
                incomplete: dispatch.incomplete,
            },
            scheduled: ScheduleReport {
                overdue: scheduled.overdue,
                oldest_due_utc: scheduled.oldest_due.map(Offset),
                quarantined: scheduled.quarantined,
            },
            consumers: health
                .consumers
                .iter()
                .map(|consumer| ConsumerReport {
                    name: &consumer.name,
                    position: consumer.position,
                    last_success_utc: consumer.last_success.map(Offset),
                })
                .collect(),
            oldest_dispatch_age: health.oldest_dispatch_age(),
            oldest_overdue_age: health.oldest_overdue_age(),
            needs_attention: health.needs_attention(),
            status: health.status(),
        }
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]
mod tests {
    use super::*;

    fn at(text: &str) -> Timestamp {
        Timestamp::parse(text).unwrap()
    }

    /// A check at ten that found one event waiting since `pending_since`, if it could tell.
    fn found(
        pending_since: Option<&str>,
        incomplete: bool,
        quarantined_timeouts: i64,
    ) -> WorkerHealth {
        WorkerHealth {
            observed: at("2026-03-14T10:00:00Z"),
            alert_after: AlertAfter::DEFAULT,
            dispatch: DispatchHealth {
                source: "DynamoDB stream",
                pending_position: Some(7),
                pending_since: pending_since.map(at),
                last_success: None,
                quarantined: None,
                attempts: None,
                retry_at: None,
                incomplete,
            },
            scheduled: ScheduleHealth {
                overdue: 0,
                oldest_due: None,
                quarantined: quarantined_timeouts,
            },
            consumers: Vec::new(),
        }
    }

    #[test]
    fn a_check_that_could_not_tell_is_unknown_and_exits_with_three() {
        let health = found(None, true, 0);

        assert_eq!(
            (health.status(), health.exit_code()),
            (Status::Unknown, 3),
            "{health:?}"
        );
        assert!(!health.needs_attention());
        let report = health.to_json().unwrap();
        assert!(report.contains("\"incomplete\":true"), "{report}");
        assert!(report.ends_with("\"status\":\"Unknown\"}"), "{report}");
    }

    #[test]
    fn work_known_to_need_attention_outranks_what_a_check_could_not_tell() {
        for health in [
            found(Some("2026-03-14T09:59:00Z"), true, 0),
            found(None, true, 1),
        ] {
            assert_eq!(
                (health.status(), health.exit_code()),
                (Status::Attention, 2),
                "{health:?}"
            );
        }
    }

    #[test]
    fn a_check_that_could_tell_is_processing_and_exits_with_zero() {
        let health = found(Some("2026-03-14T09:59:00.0000001Z"), false, 0);

        assert_eq!(
            (health.status(), health.exit_code()),
            (Status::Processing, 0)
        );
        let report = health.to_json().unwrap();
        assert!(report.contains("\"incomplete\":false"), "{report}");
    }

    #[test]
    fn a_dispatch_is_measured_from_its_own_checkpoint_or_from_the_start() {
        let last_success = Some(at("2026-03-14T09:00:00Z"));
        let consumers = [
            ConsumerProgress {
                name: "OrderList".to_owned(),
                position: 9,
                last_success: None,
            },
            ConsumerProgress {
                name: "dispatch".to_owned(),
                position: 4,
                last_success,
            },
        ];

        assert_eq!(dispatched(&consumers, "dispatch"), (4, last_success));
        assert_eq!(dispatched(&consumers, "another"), (0, None));
    }

    #[test]
    fn a_span_is_written_in_the_constant_format() {
        for (ticks, text) in [
            (0, "00:00:00"),
            (60 * TICKS_PER_SECOND, "00:01:00"),
            (297_500_000, "00:00:29.7500000"),
            (599_999_990, "00:00:59.9999990"),
            (1, "00:00:00.0000001"),
            (86_400 * TICKS_PER_SECOND, "1.00:00:00"),
            (90_000 * TICKS_PER_SECOND, "1.01:00:00"),
            (i64::from(i32::MAX) * TICKS_PER_SECOND, "24855.03:14:07"),
            (-(90 * TICKS_PER_SECOND + 5), "-00:01:30.0000005"),
        ] {
            assert_eq!(Span(ticks).to_string(), text, "{ticks}");
        }
    }

    #[test]
    fn an_instant_is_written_with_an_offset_and_its_fraction_trimmed() {
        for (wire, text) in [
            ("2026-03-14T10:00:00Z", "2026-03-14T10:00:00+00:00"),
            ("2026-03-14T09:59:30.25Z", "2026-03-14T09:59:30.25+00:00"),
            (
                "2026-03-14T10:05:00.123456Z",
                "2026-03-14T10:05:00.123456+00:00",
            ),
            ("0001-01-01T00:00:00Z", "0001-01-01T00:00:00+00:00"),
        ] {
            assert_eq!(Offset(at(wire)).to_string(), text, "{wire}");
        }
    }

    #[test]
    fn an_age_counts_ticks_and_never_goes_below_zero() {
        let observed = at("2026-03-14T10:00:00Z");

        assert_eq!(
            Span::age(observed, at("2026-03-14T09:59:00.0000001Z")),
            Span(60 * TICKS_PER_SECOND - 1)
        );
        assert_eq!(Span::age(observed, observed), Span(0));
        assert_eq!(
            Span::age(observed, at("2026-03-14T10:00:00.0000001Z")),
            Span(0)
        );
        assert_eq!(
            Span::age(Timestamp::MAX, Timestamp::MIN).to_string(),
            "3652058.23:59:59.9999999"
        );
    }

    #[test]
    fn the_threshold_reads_digits_alone_from_one_second_to_int_max() {
        for (text, seconds) in [
            ("1", 1),
            ("60", 60),
            ("090000", 90_000),
            ("2147483647", i32::MAX),
            ("00000000000000000000005", 5),
        ] {
            assert_eq!(
                AlertAfter::parse(text),
                Some(AlertAfter { seconds }),
                "{text:?}"
            );
        }
        for text in [
            "",
            "0",
            "000",
            "-1",
            "+5",
            " 5",
            "5 ",
            "5s",
            "5m",
            "1.5",
            "1,000",
            "1_000",
            "2147483648",
            "99999999999",
            "٥",
        ] {
            assert_eq!(AlertAfter::parse(text), None, "{text:?}");
        }
    }

    // The operating system completes the handshake into the listener's backlog and nothing ever
    // answers, so only the deadline ends the check. The paused clock jumps straight to it. The
    // deadline is written out rather than read from STATUS_TIMEOUT, because it is C#'s contract.
    #[tokio::test(start_paused = true)]
    async fn a_check_a_silent_database_never_answers_times_out_at_thirty_seconds() {
        let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("postgres://esrcq@{}/esrcq", silent.local_addr().unwrap());
        let config = Config::read(|key| match key {
            "EVENT_STORE_CONNECTION_STRING" | "READ_MODEL_CONNECTION_STRING" => Some(url.clone()),
            _ => None,
        })
        .unwrap();
        let started = tokio::time::Instant::now();

        let checked = check(&config, kernel::SystemClock, std::future::pending()).await;

        let waited = started.elapsed();
        assert!(matches!(checked, Err(StatusError::TimedOut)), "{checked:?}");
        let thirty_seconds = Duration::from_secs(30);
        assert!(
            (thirty_seconds..thirty_seconds + Duration::from_secs(1)).contains(&waited),
            "{waited:?}"
        );
        drop(silent);
    }
}
