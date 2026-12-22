//! What every statement in the adapter shares: its failure, reading a column, and an instant in a
//! `DATETIMEOFFSET` column.
//!
//! Three rules about text hold for every statement here (ADR 0014):
//!
//! - tiberius sends every Rust string as `NVARCHAR`. A value written to a UTF-8 `VARCHAR` column
//!   arrives as Unicode and the server converts it without loss, as C# arranges by binding text
//!   `NVARCHAR` on purpose.
//! - A key column compared to a parameter is compared through
//!   `CONVERT(VARCHAR(8000), @P1 COLLATE Latin1_General_100_CI_AS_SC_UTF8)`: the column's own
//!   type and collation, so the index on it is sought, and a conversion through UTF-8, so no
//!   character is lost on the way. A bare `NVARCHAR` comparison would convert the column instead
//!   and scan the index; a bare `CONVERT` would go through the database's code page. The length
//!   is wider than any key column, so no value is cut short to equal a stored one.
//! - tiberius does not announce UTF-8 support at login, so the server sends a UTF-8 `VARCHAR`
//!   column as `NVARCHAR`, and every character reads back as it was stored.

use chrono::{DateTime, FixedOffset, Utc};
use kernel::Timestamp;
use tiberius::{FromSql, Row};

use crate::PoolError;

/// A statement or the session under it failed.
#[derive(Debug, thiserror::Error)]
pub enum SqlError {
    #[error(transparent)]
    Pool(#[from] PoolError),
    #[error("SQL Server failed a statement")]
    Statement(#[from] tiberius::error::Error),
    #[error("SQL Server answered NULL in column {0}, which the schema declares NOT NULL")]
    Null(usize),
    #[error("SQL Server answered no row where the statement always returns one")]
    NoRow,
    /// `sp_getapplock` answered neither a grant nor, where the caller allows one, a timeout.
    #[error("could not take the lock '{resource}': sp_getapplock returned {result}")]
    Lock { resource: &'static str, result: i32 },
}

/// A column the schema declares `NOT NULL`.
pub(crate) fn column<'a, T: FromSql<'a>>(row: &'a Row, index: usize) -> Result<T, SqlError> {
    row.try_get(index)?.ok_or(SqlError::Null(index))
}

/// A column that may be `NULL`.
pub(crate) fn nullable<'a, T: FromSql<'a>>(
    row: &'a Row,
    index: usize,
) -> Result<Option<T>, SqlError> {
    Ok(row.try_get(index)?)
}

/// A text column the schema declares `NOT NULL`, owned.
pub(crate) fn text(row: &Row, index: usize) -> Result<String, SqlError> {
    column::<&str>(row, index).map(str::to_owned)
}

/// An instant in a `DATETIMEOFFSET` column, which keeps the 100-nanosecond ticks a .NET
/// `DateTime` holds and spans the same years, so every value the column holds is a `Timestamp`.
pub(crate) fn instant(row: &Row, index: usize) -> Result<Timestamp, SqlError> {
    column::<DateTime<FixedOffset>>(row, index).map(from_offset)
}

/// A `DATETIMEOFFSET` column that may be `NULL`.
pub(crate) fn nullable_instant(row: &Row, index: usize) -> Result<Option<Timestamp>, SqlError> {
    Ok(nullable::<DateTime<FixedOffset>>(row, index)?.map(from_offset))
}

/// An instant as a `DATETIMEOFFSET` parameter at offset zero, as C# binds a UTC `DateTime`, so
/// the parameter has the column's type. A `DateTime<Utc>` would bind as `DATETIME2`.
pub(crate) fn offset(instant: Timestamp) -> DateTime<FixedOffset> {
    instant.as_datetime().fixed_offset()
}

fn from_offset(value: DateTime<FixedOffset>) -> Timestamp {
    Timestamp::from_datetime(value.with_timezone(&Utc))
}

/// The first row of a statement that always answers one, such as an aggregate.
pub(crate) fn only_row(rows: Vec<Row>) -> Result<Row, SqlError> {
    rows.into_iter().next().ok_or(SqlError::NoRow)
}
