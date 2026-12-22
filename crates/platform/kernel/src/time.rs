//! Instants on the event wire, and the clock that produces them.

use std::fmt;
use std::str::FromStr;
use std::time::Duration;

use chrono::{DateTime, Datelike, NaiveDate, NaiveTime, SubsecRound, TimeDelta, Timelike, Utc};
use serde::de::{self, Deserializer, Visitor};
use serde::{Deserialize, Serialize, Serializer};

const NANOS_PER_TICK: u32 = 100;
const NANOS_PER_SECOND: u32 = 1_000_000_000;
const LAST_TICK_OF_SECOND: u32 = NANOS_PER_SECOND - NANOS_PER_TICK;
const LAST_DOTNET_YEAR: i32 = 9999;

/// A UTC instant as the event wire carries it.
///
/// The text form is the one System.Text.Json writes for a UTC `DateTime`: ISO 8601 with a `Z`
/// suffix and the fractional seconds trimmed of trailing zeros, left out entirely when zero. A
/// C# writer and this type produce the same text for the same instant, and each reads the
/// other's (ADR 0001).
///
/// Precision is 100 nanoseconds, the tick of a .NET `DateTime`. Construction truncates anything
/// finer, so every `Timestamp` survives a round trip through the C# implementation unchanged. The
/// range is a `DateTime`'s too, [`Timestamp::MIN`] to [`Timestamp::MAX`]: text outside it is
/// refused, as System.Text.Json refuses it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Timestamp(DateTime<Utc>);

/// Why text did not parse as a [`Timestamp`].
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum TimestampError {
    #[error("'{text}' is not an RFC 3339 instant: {reason}")]
    Unparseable { text: String, reason: String },
    #[error("'{text}' names a leap second, which a .NET DateTime cannot represent")]
    LeapSecond { text: String },
    #[error("'{text}' falls outside the instants a .NET DateTime can represent, years 1 to 9999")]
    BeyondDotnetRange { text: String },
    #[error("{start} plus {span:?} is later than the last instant a .NET DateTime can represent")]
    PastYear9999 { start: Timestamp, span: Duration },
    #[error(
        "{start} less {span:?} is earlier than the first instant a .NET DateTime can represent"
    )]
    BeforeYearOne { start: Timestamp, span: Duration },
}

impl Timestamp {
    /// The first instant a .NET `DateTime` holds, `DateTime.MinValue`: the start of year 1.
    pub const MIN: Self = Self::endpoint(NaiveDate::from_ymd_opt(1, 1, 1), Some(NaiveTime::MIN));

    /// The last instant a .NET `DateTime` holds, `DateTime.MaxValue`: one tick before year 10000.
    pub const MAX: Self = Self::endpoint(
        NaiveDate::from_ymd_opt(LAST_DOTNET_YEAR, 12, 31),
        NaiveTime::from_hms_nano_opt(23, 59, 59, LAST_TICK_OF_SECOND),
    );

    // Both endpoints name real instants, so the fallback never runs. It keeps the constants free
    // of a panic, and the tests pin the text of each.
    const fn endpoint(date: Option<NaiveDate>, time: Option<NaiveTime>) -> Self {
        let (Some(date), Some(time)) = (date, time) else {
            return Self(DateTime::<Utc>::MIN_UTC);
        };
        Self(DateTime::from_naive_utc_and_offset(
            date.and_time(time),
            Utc,
        ))
    }

    /// Builds a timestamp from a UTC instant, truncating it to whole 100-nanosecond ticks.
    ///
    /// The caller keeps the instant within [`Timestamp::MIN`] and [`Timestamp::MAX`]. Text gets
    /// that check from [`Timestamp::parse`], and the clock produces nothing outside it.
    ///
    /// chrono can represent a leap second; .NET cannot. A leap-second instant is clamped to the
    /// last tick of the preceding second, which keeps ordering intact. Text input never reaches
    /// this branch: [`Timestamp::parse`] rejects leap seconds outright.
    pub fn from_datetime(value: DateTime<Utc>) -> Self {
        let truncated = value.trunc_subsecs(7);
        if truncated.nanosecond() < NANOS_PER_SECOND {
            return Self(truncated);
        }
        // chrono encodes a leap second as a nanosecond field of one second or more.
        // with_nanosecond rejects only fields of two seconds or more, which the clamp is not;
        // Display clamps as well, so even the unreachable fallback formats correctly.
        Self(
            truncated
                .with_nanosecond(LAST_TICK_OF_SECOND)
                .unwrap_or(truncated),
        )
    }

    /// Parses an RFC 3339 instant with any offset, normalized to UTC. An instant before year 1 or
    /// after year 9999 in UTC is refused: C# could neither write it nor read it back.
    pub fn parse(text: &str) -> Result<Self, TimestampError> {
        let parsed =
            DateTime::parse_from_rfc3339(text).map_err(|error| TimestampError::Unparseable {
                text: text.to_owned(),
                reason: error.to_string(),
            })?;
        if parsed.nanosecond() >= NANOS_PER_SECOND {
            return Err(TimestampError::LeapSecond {
                text: text.to_owned(),
            });
        }
        let stamp = Self::from_datetime(parsed.with_timezone(&Utc));
        if stamp < Self::MIN || stamp > Self::MAX {
            return Err(TimestampError::BeyondDotnetRange {
                text: text.to_owned(),
            });
        }
        Ok(stamp)
    }

    pub const fn as_datetime(&self) -> DateTime<Utc> {
        self.0
    }

    /// The instant `span` after this one, such as the moment a timeout falls due.
    ///
    /// Fails past the end of year 9999, the last instant a .NET `DateTime` holds, where the same
    /// addition throws in C#. A later instant could be stored but never read back there.
    pub fn plus(self, span: Duration) -> Result<Self, TimestampError> {
        let past_year_9999 = || TimestampError::PastYear9999 { start: self, span };
        let delta = TimeDelta::from_std(span).map_err(|_| past_year_9999())?;
        let later = self
            .0
            .checked_add_signed(delta)
            .ok_or_else(past_year_9999)?;
        if later.year() > LAST_DOTNET_YEAR {
            return Err(past_year_9999());
        }
        Ok(Self::from_datetime(later))
    }

    /// The instant `span` before this one, such as the start of a window that ends here.
    ///
    /// Fails before the start of year 1, the first instant a .NET `DateTime` holds, where the same
    /// subtraction throws in C#.
    pub fn minus(self, span: Duration) -> Result<Self, TimestampError> {
        let before_year_one = || TimestampError::BeforeYearOne { start: self, span };
        let delta = TimeDelta::from_std(span).map_err(|_| before_year_one())?;
        let earlier = self
            .0
            .checked_sub_signed(delta)
            .ok_or_else(before_year_one)?;
        if earlier < Self::MIN.0 {
            return Err(before_year_one());
        }
        Ok(Self::from_datetime(earlier))
    }

    /// Truncates to the whole second, dropping every tick below it, as C# floors a `DateTime` by
    /// subtracting its ticks past the second. An instant never moves to a later second.
    pub fn truncated_to_seconds(self) -> Self {
        Self(self.0.trunc_subsecs(0))
    }

    /// Truncates to whole microseconds, the precision of a PostgreSQL `TIMESTAMPTZ`. The clock
    /// applies this so the `occurred_utc` column and the metadata JSON agree on every row.
    pub fn truncated_to_micros(self) -> Self {
        Self(self.0.trunc_subsecs(6))
    }
}

impl fmt::Display for Timestamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0.format("%Y-%m-%dT%H:%M:%S"))?;
        let ticks = self.0.nanosecond().min(LAST_TICK_OF_SECOND) / NANOS_PER_TICK;
        if ticks != 0 {
            let digits = format!("{ticks:07}");
            write!(f, ".{}", digits.trim_end_matches('0'))?;
        }
        f.write_str("Z")
    }
}

impl FromStr for Timestamp {
    type Err = TimestampError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        Self::parse(text)
    }
}

impl Serialize for Timestamp {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for Timestamp {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct TimestampVisitor;

        impl Visitor<'_> for TimestampVisitor {
            type Value = Timestamp;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("an RFC 3339 UTC instant such as 2026-03-14T09:26:53.5897932Z")
            }

            fn visit_str<E: de::Error>(self, text: &str) -> Result<Timestamp, E> {
                Timestamp::parse(text).map_err(E::custom)
            }
        }

        deserializer.deserialize_str(TimestampVisitor)
    }
}

/// The source of "now" for everything that stamps an event. Injected so tests control time.
pub trait Clock: Send + Sync {
    fn now(&self) -> Timestamp;
}

/// A borrowed clock is the clock, so a service can lend the one it owns.
impl<T: Clock> Clock for &T {
    fn now(&self) -> Timestamp {
        T::now(self)
    }
}

/// The wall clock, truncated to the microsecond precision PostgreSQL stores.
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> Timestamp {
        Timestamp::from_datetime(Utc::now()).truncated_to_micros()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn roundtrip(text: &str) -> String {
        Timestamp::parse(text).unwrap().to_string()
    }

    #[test]
    fn formats_like_system_text_json_trimming_trailing_zeros() {
        assert_eq!(
            roundtrip("2026-03-14T09:26:53.5897932Z"),
            "2026-03-14T09:26:53.5897932Z"
        );
        assert_eq!(
            roundtrip("2026-03-14T09:27:10.2500000Z"),
            "2026-03-14T09:27:10.25Z"
        );
        assert_eq!(
            roundtrip("2026-03-14T09:29:30.000001Z"),
            "2026-03-14T09:29:30.000001Z"
        );
    }

    #[test]
    fn omits_the_fraction_when_it_is_zero() {
        assert_eq!(
            roundtrip("2026-03-14T09:28:00.000Z"),
            "2026-03-14T09:28:00Z"
        );
    }

    #[test]
    fn truncates_below_one_tick() {
        assert_eq!(
            roundtrip("2026-03-14T09:26:53.123456789Z"),
            "2026-03-14T09:26:53.1234567Z"
        );
    }

    #[test]
    fn normalizes_an_offset_to_utc() {
        assert_eq!(
            roundtrip("2026-03-14T11:26:53+02:00"),
            "2026-03-14T09:26:53Z"
        );
    }

    #[test]
    fn rejects_text_without_an_offset() {
        assert!(matches!(
            Timestamp::parse("2026-03-14T09:26:53"),
            Err(TimestampError::Unparseable { .. })
        ));
    }

    #[test]
    fn rejects_a_leap_second() {
        assert!(matches!(
            Timestamp::parse("2016-12-31T23:59:60Z"),
            Err(TimestampError::LeapSecond { .. })
        ));
    }

    #[test]
    fn truncation_to_micros_drops_the_seventh_digit() {
        let stamp = Timestamp::parse("2026-03-14T09:26:53.5897932Z").unwrap();
        assert_eq!(
            stamp.truncated_to_micros().to_string(),
            "2026-03-14T09:26:53.589793Z"
        );
    }

    #[test]
    fn serializes_as_a_json_string() {
        let stamp = Timestamp::parse("2026-03-14T09:26:53.5Z").unwrap();
        assert_eq!(
            serde_json::to_string(&stamp).unwrap(),
            "\"2026-03-14T09:26:53.5Z\""
        );
        let back: Timestamp = serde_json::from_str("\"2026-03-14T09:26:53.5Z\"").unwrap();
        assert_eq!(back, stamp);
    }

    #[test]
    fn adding_a_span_keeps_every_tick() {
        let start = Timestamp::parse("2026-03-14T09:26:53.5897932Z").unwrap();
        let later = start.plus(Duration::from_secs(3_600)).unwrap();
        assert_eq!(later.to_string(), "2026-03-14T10:26:53.5897932Z");
    }

    #[test]
    fn adding_days_crosses_the_end_of_a_month() {
        let start = Timestamp::parse("2026-02-27T23:00:00Z").unwrap();
        let later = start.plus(Duration::from_secs(2 * 86_400)).unwrap();
        assert_eq!(later.to_string(), "2026-03-01T23:00:00Z");
    }

    #[test]
    fn adding_past_the_last_instant_dotnet_holds_fails_as_it_does_in_csharp() {
        let start = Timestamp::parse("9999-12-31T23:00:00Z").unwrap();
        assert_eq!(
            start.plus(Duration::from_secs(3_599)).unwrap().to_string(),
            "9999-12-31T23:59:59Z"
        );
        assert!(matches!(
            start.plus(Duration::from_secs(3_600)),
            Err(TimestampError::PastYear9999 { .. })
        ));
    }

    #[test]
    fn subtracting_a_span_keeps_every_tick() {
        let start = Timestamp::parse("2026-03-14T09:26:53.5897932Z").unwrap();
        let earlier = start.minus(Duration::from_secs(300)).unwrap();
        assert_eq!(earlier.to_string(), "2026-03-14T09:21:53.5897932Z");
    }

    #[test]
    fn subtracting_crosses_the_start_of_a_month() {
        let start = Timestamp::parse("2026-03-01T00:02:00Z").unwrap();
        let earlier = start.minus(Duration::from_secs(300)).unwrap();
        assert_eq!(earlier.to_string(), "2026-02-28T23:57:00Z");
    }

    #[test]
    fn subtracting_before_the_first_instant_dotnet_holds_fails_as_it_does_in_csharp() {
        let five_minutes = Duration::from_secs(300);
        let start = Timestamp::parse("0001-01-01T00:05:00Z").unwrap();
        assert_eq!(start.minus(five_minutes).unwrap(), Timestamp::MIN);
        assert_eq!(
            Timestamp::MIN.minus(Duration::ZERO).unwrap(),
            Timestamp::MIN
        );

        let a_tick_earlier = Timestamp::parse("0001-01-01T00:04:59.9999999Z").unwrap();
        let refused = a_tick_earlier.minus(five_minutes).unwrap_err();
        assert_eq!(
            refused,
            TimestampError::BeforeYearOne {
                start: a_tick_earlier,
                span: five_minutes
            }
        );
        assert_eq!(
            refused.to_string(),
            "0001-01-01T00:04:59.9999999Z less 300s is earlier than the first instant a .NET \
             DateTime can represent"
        );
        assert!(Timestamp::MIN.minus(Duration::from_nanos(1)).is_err());
        assert!(Timestamp::MAX.minus(Duration::MAX).is_err());
    }

    #[test]
    fn truncating_to_seconds_drops_every_tick_below_the_second() {
        for (text, second) in [
            ("2026-03-14T09:26:53.9999999Z", "2026-03-14T09:26:53Z"),
            ("2026-03-14T09:26:53.0000001Z", "2026-03-14T09:26:53Z"),
            ("2026-03-14T09:26:53Z", "2026-03-14T09:26:53Z"),
            ("1999-06-30T12:00:00.9999995Z", "1999-06-30T12:00:00Z"),
        ] {
            let stamp = Timestamp::parse(text).unwrap();
            assert_eq!(stamp.truncated_to_seconds().to_string(), second, "{text}");
        }
        assert_eq!(
            Timestamp::MAX.truncated_to_seconds().to_string(),
            "9999-12-31T23:59:59Z"
        );
        assert_eq!(Timestamp::MIN.truncated_to_seconds(), Timestamp::MIN);
    }

    #[test]
    fn the_endpoints_are_the_first_and_last_instants_dotnet_holds() {
        assert_eq!(Timestamp::MIN.to_string(), "0001-01-01T00:00:00Z");
        assert_eq!(Timestamp::MAX.to_string(), "9999-12-31T23:59:59.9999999Z");
        assert_eq!(
            Timestamp::parse("0001-01-01T00:00:00Z").unwrap(),
            Timestamp::MIN
        );
        assert_eq!(
            Timestamp::parse("9999-12-31T23:59:59.9999999Z").unwrap(),
            Timestamp::MAX
        );
    }

    #[test]
    fn rejects_an_instant_dotnet_cannot_hold() {
        for text in [
            "0000-12-31T23:59:59.9999999Z",
            "0001-01-01T00:59:59+01:00",
            "9999-12-31T23:59:59-00:01",
        ] {
            assert!(
                matches!(
                    Timestamp::parse(text),
                    Err(TimestampError::BeyondDotnetRange { .. })
                ),
                "{text}"
            );
        }
        // An offset that lands back inside the range is fine.
        assert_eq!(
            Timestamp::parse("0001-01-01T01:00:00+01:00").unwrap(),
            Timestamp::MIN
        );
        assert_eq!(
            Timestamp::parse("9999-12-31T22:59:59.9999999-01:00").unwrap(),
            Timestamp::MAX
        );
    }

    #[test]
    fn the_system_clock_stops_at_microseconds() {
        let now = SystemClock.now().as_datetime();
        assert_eq!(now.nanosecond() % 1_000, 0);
    }
}
