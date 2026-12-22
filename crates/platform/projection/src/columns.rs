//! What a PostgreSQL column does to a value it stores, for the in-memory tables that must match
//! it, and the text a reader of the column sees.
//!
//! A read model's in-memory tables pass every value their SQL stores through the same rule, so a
//! specification that holds in memory holds against the database. The PostgreSQL run of the same
//! specification checks that each rule here is the one PostgreSQL applies.

use std::sync::LazyLock;

use chrono::{DateTime, SubsecRound, TimeDelta, Utc};
use kernel::{Timestamp, TimestampError};
use rust_decimal::{Decimal, RoundingStrategy};
use serde_json::Value;
use uuid::Uuid;

mod jsonb;

pub use jsonb::jsonb;

/// A value or a row a statement cannot write. PostgreSQL refuses a value its column cannot hold
/// and a row whose key its table already holds, and C# throws computing an instant a .NET
/// `DateTime` cannot hold before PostgreSQL sees it. Either way the delivery fails, so the
/// in-memory tables refuse the value too.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ColumnError {
    #[error("{value} does not fit a NUMERIC({precision},4) column")]
    NumericOverflow { value: Decimal, precision: u32 },
    #[error("{stored} + {delta} does not fit an INTEGER column")]
    IntegerOverflow { stored: i32, delta: i32 },
    /// An instant a statement computes from another, such as where a retention window starts,
    /// outside the years a .NET `DateTime` holds.
    #[error(transparent)]
    Instant(#[from] TimestampError),
    /// A plain `INSERT` of a row whose primary key the table already holds. The constraint is
    /// named as PostgreSQL names it.
    #[error("duplicate key value violates unique constraint \"{constraint}\"")]
    DuplicateKey { constraint: &'static str },
    /// JSON a `JSONB` column refuses (see [`jsonb`]).
    #[error("a JSONB column cannot hold this value: {reason}")]
    Jsonb { reason: String },
}

/// The money columns' scale. The C# monetary contract admits nothing finer, so a value a command
/// wrote never rounds here.
const MONEY_SCALE: u32 = 4;

/// A `NUMERIC(18,4)` column, the type of every amount an order, a line or a payment holds: the
/// value rounded half away from zero to four places and carried at exactly four, as PostgreSQL
/// stores it, or refused when its integer part needs more than fourteen digits.
pub fn numeric_18_4(value: Decimal) -> Result<Decimal, ColumnError> {
    numeric(value, 18)
}

/// A `NUMERIC(28,4)` column, the customer summary's lifetime value: ten integer digits more than
/// an order's total, so the sum of as many totals as an `INTEGER` count can hold still fits. The
/// value rounds as in [`numeric_18_4`] and is refused when its integer part needs more than
/// twenty-four digits.
pub fn numeric_28_4(value: Decimal) -> Result<Decimal, ColumnError> {
    numeric(value, 28)
}

// Carried at scale four, the mantissa is the value's digits, and a column of this precision holds
// fewer than 10^precision of them. A value too large to carry four places at all is larger than
// either column holds.
fn numeric(value: Decimal, precision: u32) -> Result<Decimal, ColumnError> {
    let mut rounded =
        value.round_dp_with_strategy(MONEY_SCALE, RoundingStrategy::MidpointAwayFromZero);
    rounded.rescale(MONEY_SCALE);
    if rounded.scale() != MONEY_SCALE || rounded.mantissa().unsigned_abs() >= 10_u128.pow(precision)
    {
        return Err(ColumnError::NumericOverflow { value, precision });
    }
    Ok(rounded)
}

/// `stored + delta` in an `INTEGER` column, the sum a statement such as
/// `SET quantity = quantity + $1` stores: refused when it falls outside 32 bits, as PostgreSQL
/// refuses it with "integer out of range" rather than wrap.
pub fn integer_sum(stored: i32, delta: i32) -> Result<i32, ColumnError> {
    stored
        .checked_add(delta)
        .ok_or(ColumnError::IntegerOverflow { stored, delta })
}

// Both drivers count a TIMESTAMPTZ in microseconds from this instant and drop finer ticks by
// integer division, which truncates toward it.
static POSTGRES_EPOCH: LazyLock<DateTime<Utc>> =
    LazyLock::new(|| DateTime::UNIX_EPOCH + TimeDelta::days(10_957));

/// A `TIMESTAMPTZ` column: whole microseconds. Npgsql and sqlx both send the microseconds since
/// 2000-01-01 by integer division, so the ticks below a microsecond go toward that instant: down
/// after it, up before it. The last instant a .NET `DateTime` holds is the exception: Npgsql
/// writes it as `infinity`, which reads back whole, and so does `projection_postgres::Timestamptz`.
pub fn timestamptz(value: Timestamp) -> Timestamp {
    if value == Timestamp::MAX {
        return value;
    }
    let instant = value.as_datetime();
    let floor = instant.trunc_subsecs(6);
    if floor == instant || instant >= *POSTGRES_EPOCH {
        return Timestamp::from_datetime(floor);
    }
    Timestamp::from_datetime(floor + TimeDelta::microseconds(1))
}

/// A `UUID` column as text: hyphenated and lowercase.
pub fn uuid_text(value: Uuid) -> Value {
    Value::String(value.hyphenated().to_string())
}

/// A `TIMESTAMPTZ` column as text: the wire's UTC form, trailing zeros trimmed.
pub fn instant_text(value: Timestamp) -> Value {
    Value::String(value.to_string())
}

/// A `NUMERIC` column as text, at the column's scale.
pub fn numeric_text(value: Decimal) -> Value {
    Value::String(value.to_string())
}

/// A nullable column: `null` when empty.
pub fn nullable(value: Option<Value>) -> Value {
    value.unwrap_or(Value::Null)
}

#[cfg(test)]
mod tests {
    #![allow(
        clippy::unwrap_used,
        reason = "test code: a broken assumption should fail the test at the line that made it"
    )]

    use super::*;

    fn decimal(text: &str) -> Decimal {
        text.parse().unwrap()
    }

    fn instant(text: &str) -> Timestamp {
        Timestamp::parse(text).unwrap()
    }

    #[test]
    fn an_amount_is_carried_at_four_places() {
        assert_eq!(
            numeric_18_4(decimal("30.5")).unwrap().to_string(),
            "30.5000"
        );
        assert_eq!(numeric_18_4(decimal("7")).unwrap().to_string(), "7.0000");
    }

    #[test]
    fn a_fifth_place_rounds_half_away_from_zero() {
        assert_eq!(
            numeric_18_4(decimal("0.00005")).unwrap().to_string(),
            "0.0001"
        );
        assert_eq!(
            numeric_18_4(decimal("-0.00005")).unwrap().to_string(),
            "-0.0001"
        );
        assert_eq!(
            numeric_18_4(decimal("0.00004")).unwrap().to_string(),
            "0.0000"
        );
        // PostgreSQL has no negative zero, and neither does the text of this one.
        assert_eq!(
            numeric_18_4(decimal("-0.00004")).unwrap().to_string(),
            "0.0000"
        );
    }

    #[test]
    fn an_integer_part_of_fifteen_digits_is_refused() {
        let largest = decimal("99999999999999.9999");
        assert_eq!(numeric_18_4(largest).unwrap(), largest);
        assert_eq!(
            numeric_18_4(decimal("100000000000000")),
            Err(ColumnError::NumericOverflow {
                value: decimal("100000000000000"),
                precision: 18
            })
        );
        // Rounding can carry a value over the limit, as it does in PostgreSQL.
        assert!(numeric_18_4(decimal("99999999999999.99995")).is_err());
        assert!(numeric_18_4(decimal("-100000000000000")).is_err());
        assert!(numeric_18_4(Decimal::MAX).is_err());
    }

    #[test]
    fn a_lifetime_value_holds_twenty_four_integer_digits() {
        let largest = decimal("999999999999999999999999.9999");
        assert_eq!(numeric_28_4(largest).unwrap(), largest);
        assert_eq!(
            numeric_28_4(decimal("120000000000000.24"))
                .unwrap()
                .to_string(),
            "120000000000000.2400"
        );
        assert_eq!(
            numeric_28_4(decimal("-0.00005")).unwrap().to_string(),
            "-0.0001"
        );
        assert_eq!(
            numeric_28_4(decimal("1000000000000000000000000")),
            Err(ColumnError::NumericOverflow {
                value: decimal("1000000000000000000000000"),
                precision: 28
            })
        );
        assert!(numeric_28_4(decimal("-1000000000000000000000000")).is_err());
        // Too large to carry four places at all.
        assert!(numeric_28_4(Decimal::MAX).is_err());
        assert!(numeric_28_4(Decimal::MIN).is_err());
    }

    #[test]
    fn an_integer_sum_is_refused_outside_32_bits() {
        assert_eq!(integer_sum(7, -10), Ok(-3));
        assert_eq!(integer_sum(i32::MAX, 0), Ok(i32::MAX));
        assert_eq!(integer_sum(i32::MIN, 0), Ok(i32::MIN));
        assert_eq!(integer_sum(i32::MAX - 1, 1), Ok(i32::MAX));
        assert_eq!(
            integer_sum(i32::MAX, 1),
            Err(ColumnError::IntegerOverflow {
                stored: i32::MAX,
                delta: 1
            })
        );
        assert!(integer_sum(i32::MIN, -1).is_err());
        assert!(integer_sum(i32::MIN, i32::MIN).is_err());
    }

    #[test]
    fn a_tick_below_a_microsecond_goes_toward_the_year_2000() {
        assert_eq!(
            timestamptz(instant("2026-03-14T10:00:00.1234567Z")),
            instant("2026-03-14T10:00:00.123456Z")
        );
        assert_eq!(
            timestamptz(instant("1999-12-31T23:59:59.1234567Z")),
            instant("1999-12-31T23:59:59.123457Z")
        );
        assert_eq!(
            timestamptz(instant("2026-03-14T10:00:00.123456Z")),
            instant("2026-03-14T10:00:00.123456Z")
        );
    }

    #[test]
    fn the_last_instant_dotnet_holds_reads_back_whole() {
        assert_eq!(timestamptz(Timestamp::MAX), Timestamp::MAX);
        assert_eq!(timestamptz(Timestamp::MIN), Timestamp::MIN);
        assert_eq!(
            timestamptz(instant("9999-12-31T23:59:59.9999998Z")),
            instant("9999-12-31T23:59:59.999999Z")
        );
    }

    #[test]
    fn the_epoch_is_the_first_instant_of_2000() {
        assert_eq!(POSTGRES_EPOCH.to_rfc3339(), "2000-01-01T00:00:00+00:00");
    }
}
