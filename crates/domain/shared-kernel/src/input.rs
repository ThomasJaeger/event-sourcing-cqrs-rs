//! The input rules every command shares, applied before a decision records anything.
//!
//! These guard new events only. Historical events replay through `evolve` untouched, so a rule
//! added later never makes the existing corpus unreadable (Chapter 11).
//!
//! Two C# rules have no Rust counterpart because the type system already enforces them: a Rust
//! `String` is always valid Unicode, and a `Money` always has a currency.

use kernel::DomainError;
use rust_decimal::Decimal;
use uuid::Uuid;

use crate::address::Address;
use crate::money::Money;

/// The largest amount the shared monetary contract admits, sized to the read models'
/// `NUMERIC(18, 4)` columns.
pub const MAXIMUM_AMOUNT: Decimal = Decimal::from_parts(0xA763_FFFF, 0x0DE0_B6B3, 0, false, 4);

/// A command input that breaks a shared rule. Messages match the C# `CommandInput` text.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum InputError {
    #[error("{field} must not be empty.")]
    EmptyId { field: &'static str },
    #[error("{field} must be non-empty.")]
    BlankText { field: &'static str },
    #[error("{field} must not contain a NUL character.")]
    ContainsNul { field: &'static str },
    #[error("{field} exceeds the supported monetary range.")]
    AmountOutOfRange { field: &'static str },
    #[error("{field} cannot have more than four fractional digits.")]
    TooManyFractionalDigits { field: &'static str },
}

impl DomainError for InputError {
    fn code(&self) -> &'static str {
        match self {
            Self::EmptyId { .. } => "empty_id",
            Self::BlankText { .. } => "blank_text",
            Self::ContainsNul { .. } => "contains_nul",
            Self::AmountOutOfRange { .. } => "amount_out_of_range",
            Self::TooManyFractionalDigits { .. } => "too_many_fractional_digits",
        }
    }
}

pub fn require_id(id: Uuid, field: &'static str) -> Result<(), InputError> {
    if id.is_nil() {
        return Err(InputError::EmptyId { field });
    }
    Ok(())
}

/// Non-blank text with no NUL. PostgreSQL backs every read model and cannot store NUL in `TEXT`
/// or `JSONB`, so the rule holds whichever event store is configured.
pub fn require_text(value: &str, field: &'static str) -> Result<(), InputError> {
    if is_blank(value) {
        return Err(InputError::BlankText { field });
    }
    require_supported_text(value, field)
}

/// Empty or only whitespace, the same test C#'s `string.IsNullOrWhiteSpace` makes. For an
/// aggregate that words its own refusal of blank text; one definition keeps every field agreeing
/// on what blank means.
pub fn is_blank(value: &str) -> bool {
    value.trim().is_empty()
}

/// Text the stores can hold. For a field whose aggregate words its own blank check, so only the
/// NUL rule is shared.
pub fn require_supported_text(value: &str, field: &'static str) -> Result<(), InputError> {
    if value.contains('\0') {
        return Err(InputError::ContainsNul { field });
    }
    Ok(())
}

pub fn require_amount(value: &Money, field: &'static str) -> Result<(), InputError> {
    let amount = value.amount();
    if amount < -MAXIMUM_AMOUNT || amount > MAXIMUM_AMOUNT {
        return Err(InputError::AmountOutOfRange { field });
    }
    if amount.round_dp(4) != amount {
        return Err(InputError::TooManyFractionalDigits { field });
    }
    Ok(())
}

pub fn require_address(address: &Address) -> Result<(), InputError> {
    require_text(&address.street, "Shipping street")?;
    require_text(&address.city, "Shipping city")?;
    require_text(&address.postal_code, "Shipping postal code")?;
    require_text(&address.country, "Shipping country")
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use super::*;
    use crate::money::Currency;

    fn usd(amount: &str) -> Money {
        Money::new(Decimal::from_str(amount).unwrap(), Currency::USD)
    }

    #[test]
    fn the_maximum_is_the_numeric_18_4_ceiling() {
        assert_eq!(MAXIMUM_AMOUNT.to_string(), "99999999999999.9999");
    }

    #[test]
    fn amounts_at_the_limit_pass_and_past_it_fail() {
        assert_eq!(
            require_amount(&usd("99999999999999.9999"), "Unit price"),
            Ok(())
        );
        assert_eq!(
            require_amount(&usd("-99999999999999.9999"), "Unit price"),
            Ok(())
        );
        assert_eq!(
            require_amount(&usd("100000000000000"), "Unit price"),
            Err(InputError::AmountOutOfRange {
                field: "Unit price"
            })
        );
    }

    #[test]
    fn a_fifth_fractional_digit_fails_but_a_trailing_zero_does_not() {
        assert_eq!(require_amount(&usd("1.23450"), "Unit price"), Ok(()));
        assert_eq!(
            require_amount(&usd("1.23456"), "Unit price"),
            Err(InputError::TooManyFractionalDigits {
                field: "Unit price"
            })
        );
    }

    #[test]
    fn whitespace_is_blank_and_nul_is_refused() {
        assert_eq!(
            require_text(" \t\u{a0}", "SKU"),
            Err(InputError::BlankText { field: "SKU" })
        );
        assert_eq!(
            require_text("A\0B", "SKU"),
            Err(InputError::ContainsNul { field: "SKU" })
        );
        assert_eq!(require_text("SKU-1", "SKU"), Ok(()));
    }

    #[test]
    fn supported_text_refuses_nul_but_leaves_blank_text_to_the_caller() {
        assert_eq!(require_supported_text("   ", "Refund reason"), Ok(()));
        assert_eq!(
            require_supported_text("Damaged\0", "Refund reason"),
            Err(InputError::ContainsNul {
                field: "Refund reason"
            })
        );
    }

    #[test]
    fn the_nil_uuid_is_an_empty_id() {
        assert_eq!(
            require_id(Uuid::nil(), "Order id"),
            Err(InputError::EmptyId { field: "Order id" })
        );
    }
}
