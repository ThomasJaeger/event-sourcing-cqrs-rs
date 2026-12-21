//! Instants on the event wire, and the clock that produces them.

use std::fmt;
use std::str::FromStr;

use chrono::{DateTime, SubsecRound, Timelike, Utc};
use serde::de::{self, Deserializer, Visitor};
use serde::{Deserialize, Serialize, Serializer};

const NANOS_PER_TICK: u32 = 100;
const NANOS_PER_SECOND: u32 = 1_000_000_000;
const LAST_TICK_OF_SECOND: u32 = NANOS_PER_SECOND - NANOS_PER_TICK;

/// A UTC instant as the event wire carries it.
///
/// The text form is the one System.Text.Json writes for a UTC `DateTime`: ISO 8601 with a `Z`
/// suffix and the fractional seconds trimmed of trailing zeros, left out entirely when zero. A
/// C# writer and this type produce the same text for the same instant, and each reads the
/// other's (ADR 0001).
///
/// Precision is 100 nanoseconds, the tick of a .NET `DateTime`. Construction truncates anything
/// finer, so every `Timestamp` survives a round trip through the C# implementation unchanged.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Timestamp(DateTime<Utc>);

/// Why text did not parse as a [`Timestamp`].
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum TimestampError {
    #[error("'{text}' is not an RFC 3339 instant: {reason}")]
    Unparseable { text: String, reason: String },
    #[error("'{text}' names a leap second, which a .NET DateTime cannot represent")]
    LeapSecond { text: String },
}

impl Timestamp {
    /// Builds a timestamp from a UTC instant, truncating it to whole 100-nanosecond ticks.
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

    /// Parses an RFC 3339 instant with any offset, normalized to UTC.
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
        Ok(Self::from_datetime(parsed.with_timezone(&Utc)))
    }

    pub const fn as_datetime(&self) -> DateTime<Utc> {
        self.0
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
    fn the_system_clock_stops_at_microseconds() {
        let now = SystemClock.now().as_datetime();
        assert_eq!(now.nanosecond() % 1_000, 0);
    }
}
