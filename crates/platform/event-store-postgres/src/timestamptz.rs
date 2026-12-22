//! The shared schema's `TIMESTAMPTZ` columns, written and read the way Npgsql writes and reads a
//! .NET `DateTime`.

use std::mem;

use chrono::{DateTime, FixedOffset, NaiveDate, NaiveTime, TimeDelta, TimeZone as _, Utc};
use kernel::Timestamp;
use sqlx::encode::IsNull;
use sqlx::error::BoxDynError;
use sqlx::postgres::{PgArgumentBuffer, PgTypeInfo, PgValueFormat, PgValueRef, Postgres};
use sqlx::{Decode, Encode, Type};

/// A [`Timestamp`] in a `TIMESTAMPTZ` column of the shared schema, encoded the way Npgsql encodes
/// a .NET `DateTime`, so a row reads the same whichever implementation wrote it (ADR 0001).
///
/// The column counts whole microseconds from 2000-01-01, and the ticks below a microsecond are
/// dropped toward that instant: down after it, up before it. [`Timestamp::MIN`] and
/// [`Timestamp::MAX`], `DateTime.MinValue` and `DateTime.MaxValue`, are written as `-infinity`
/// and `infinity`, and the infinities read back as those two instants. A finite value outside
/// them fails to read, as it fails in Npgsql, because no `Timestamp` holds it.
///
/// Text, which `raw_sql` receives, is read in PostgreSQL's ISO form in any session time zone,
/// including the offsets to the second and the BC dates a zone's local mean time gives early
/// instants. sqlx opens every session with that form and in UTC; a session that sets another
/// `DateStyle` gets an error naming the text.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Timestamptz(pub Timestamp);

impl Type<Postgres> for Timestamptz {
    fn type_info() -> PgTypeInfo {
        <DateTime<Utc> as Type<Postgres>>::type_info()
    }
}

impl Encode<'_, Postgres> for Timestamptz {
    fn encode_by_ref(&self, buf: &mut PgArgumentBuffer) -> Result<IsNull, BoxDynError> {
        if self.0 == Timestamp::MIN {
            return Encode::<Postgres>::encode(i64::MIN, buf);
        }
        if self.0 == Timestamp::MAX {
            return Encode::<Postgres>::encode(i64::MAX, buf);
        }
        // sqlx divides the interval since 2000-01-01 into microseconds as Npgsql does, by
        // integer division, so the finite case is its encoding of the instant.
        Encode::<Postgres>::encode(self.0.as_datetime(), buf)
    }

    fn size_hint(&self) -> usize {
        mem::size_of::<i64>()
    }
}

impl<'r> Decode<'r, Postgres> for Timestamptz {
    fn decode(value: PgValueRef<'r>) -> Result<Self, BoxDynError> {
        let instant = match value.format() {
            PgValueFormat::Binary => match <i64 as Decode<Postgres>>::decode(value)? {
                i64::MIN => return Ok(Self(Timestamp::MIN)),
                i64::MAX => return Ok(Self(Timestamp::MAX)),
                micros => postgres_epoch()
                    .checked_add_signed(TimeDelta::microseconds(micros))
                    .ok_or_else(|| {
                        format!("TIMESTAMPTZ {micros} microseconds from 2000-01-01 is out of range")
                    })?,
            },
            PgValueFormat::Text => match value.as_str()? {
                "-infinity" => return Ok(Self(Timestamp::MIN)),
                "infinity" => return Ok(Self(Timestamp::MAX)),
                text => parse_iso(text).ok_or_else(|| {
                    format!("TIMESTAMPTZ text '{text}' is not in PostgreSQL's ISO form")
                })?,
            },
        };
        let stamp = Timestamp::from_datetime(instant);
        if stamp < Timestamp::MIN || stamp > Timestamp::MAX {
            return Err(format!(
                "TIMESTAMPTZ {instant} is outside the instants a .NET DateTime holds"
            )
            .into());
        }
        Ok(Self(stamp))
    }
}

// PostgreSQL's ISO output of a TIMESTAMPTZ: the instant in the session's zone, the offset to
// the second, and " BC" before year 1, as in `0001-12-31 16:07:02-07:52:58 BC`.
fn parse_iso(text: &str) -> Option<DateTime<Utc>> {
    let (text, before_christ) = match text.strip_suffix(" BC") {
        Some(rest) => (rest, true),
        None => (text, false),
    };
    let (date, time_and_offset) = text.split_once(' ')?;
    let (time, offset) = time_and_offset.split_at(time_and_offset.rfind(['+', '-'])?);

    let mut fields = date.splitn(3, '-');
    let year: i32 = fields.next()?.parse().ok()?;
    let month: u32 = fields.next()?.parse().ok()?;
    let day: u32 = fields.next()?.parse().ok()?;
    // Year 1 BC is year 0 of the proleptic Gregorian calendar chrono counts in.
    let year = if before_christ { 1 - year } else { year };
    let local = NaiveDate::from_ymd_opt(year, month, day)?
        .and_time(NaiveTime::parse_from_str(time, "%H:%M:%S%.f").ok()?);

    let (sign, offset) = offset.split_at(1);
    let mut parts = offset.split(':');
    let mut seconds = 0;
    for unit in [3600, 60, 1] {
        let Some(part) = parts.next() else { break };
        if part.len() != 2 || !part.bytes().all(|byte| byte.is_ascii_digit()) {
            return None;
        }
        seconds += part.parse::<i32>().ok()? * unit;
    }
    if parts.next().is_some() {
        return None;
    }
    let offset = FixedOffset::east_opt(if sign == "-" { -seconds } else { seconds })?;
    offset
        .from_local_datetime(&local)
        .single()
        .map(|instant| instant.with_timezone(&Utc))
}

fn postgres_epoch() -> DateTime<Utc> {
    DateTime::UNIX_EPOCH + TimeDelta::days(10_957)
}
