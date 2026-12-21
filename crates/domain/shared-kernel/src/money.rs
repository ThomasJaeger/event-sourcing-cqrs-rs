use std::fmt::{self, Write as _};

use kernel::DomainError;
use rust_decimal::{Decimal, RoundingStrategy};
use serde::de::{self, Deserializer};
use serde::ser::{self, SerializeStruct, Serializer};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

/// Why a money operation was refused.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum MoneyError {
    #[error("Currency code '{code}' is not a valid ISO-4217 three-letter uppercase code.")]
    InvalidCurrencyCode { code: String },
    #[error("Cannot operate on {left} and {right}: currencies must match.")]
    CurrencyMismatch { left: Currency, right: Currency },
    #[error("The result of a money operation exceeds the decimal range.")]
    Overflow,
}

impl DomainError for MoneyError {
    fn code(&self) -> &'static str {
        match self {
            Self::InvalidCurrencyCode { .. } => "invalid_currency_code",
            Self::CurrencyMismatch { .. } => "currency_mismatch",
            Self::Overflow => "money_overflow",
        }
    }
}

/// An ISO-4217 currency, identified by its three-letter uppercase code alone.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Currency {
    code: [u8; 3],
}

impl Currency {
    pub const USD: Currency = Currency { code: *b"USD" };
    pub const EUR: Currency = Currency { code: *b"EUR" };
    pub const GBP: Currency = Currency { code: *b"GBP" };
    pub const JPY: Currency = Currency { code: *b"JPY" };

    pub fn new(code: &str) -> Result<Self, MoneyError> {
        match code.as_bytes() {
            &[a, b, c] if [a, b, c].iter().all(u8::is_ascii_uppercase) => {
                Ok(Self { code: [a, b, c] })
            }
            _ => Err(MoneyError::InvalidCurrencyCode {
                code: code.to_owned(),
            }),
        }
    }

    /// The currency's minor-unit precision. Unknown codes of a valid shape default to two, the
    /// same table and default the C# `Currency` uses.
    pub fn decimal_places(&self) -> u32 {
        match &self.code {
            b"JPY" => 0,
            b"BHD" => 3,
            _ => 2,
        }
    }
}

impl fmt::Display for Currency {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.code
            .iter()
            .try_for_each(|&byte| f.write_char(char::from(byte)))
    }
}

/// An amount in one currency. Fowler's Money pattern, as in the C# shared kernel.
///
/// Equality is numeric: 12.5 USD equals 12.50 USD. The amount keeps the scale it was built with,
/// so the wire text matches what C# writes for the same value (ADR 0001).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Money {
    amount: Decimal,
    currency: Currency,
}

impl Money {
    pub const fn new(amount: Decimal, currency: Currency) -> Self {
        Self { amount, currency }
    }

    pub const fn zero(currency: Currency) -> Self {
        Self::new(Decimal::ZERO, currency)
    }

    pub const fn amount(&self) -> Decimal {
        self.amount
    }

    pub const fn currency(&self) -> Currency {
        self.currency
    }

    pub fn is_negative(&self) -> bool {
        self.amount < Decimal::ZERO
    }

    pub fn is_zero(&self) -> bool {
        self.amount.is_zero()
    }

    pub fn checked_add(&self, other: &Money) -> Result<Money, MoneyError> {
        self.ensure_same_currency(other)?;
        let sum = self
            .amount
            .checked_add(other.amount)
            .ok_or(MoneyError::Overflow)?;
        Ok(Money::new(sum, self.currency))
    }

    pub fn checked_sub(&self, other: &Money) -> Result<Money, MoneyError> {
        self.ensure_same_currency(other)?;
        let difference = self
            .amount
            .checked_sub(other.amount)
            .ok_or(MoneyError::Overflow)?;
        Ok(Money::new(difference, self.currency))
    }

    /// Multiplies by a scalar and rounds to the currency's precision with banker's rounding
    /// (half to even). The rule lives at every multiplication, a line subtotal included.
    pub fn multiplied_by(&self, scalar: Decimal) -> Result<Money, MoneyError> {
        let product = self
            .amount
            .checked_mul(scalar)
            .ok_or(MoneyError::Overflow)?;
        let rounded = product.round_dp_with_strategy(
            self.currency.decimal_places(),
            RoundingStrategy::MidpointNearestEven,
        );
        Ok(Money::new(rounded, self.currency))
    }

    fn ensure_same_currency(&self, other: &Money) -> Result<(), MoneyError> {
        if self.currency != other.currency {
            return Err(MoneyError::CurrencyMismatch {
                left: self.currency,
                right: other.currency,
            });
        }
        Ok(())
    }
}

impl fmt::Display for Money {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {}", self.amount, self.currency)
    }
}

// The wire shape is the one System.Text.Json gives the C# record, computed members included:
//   {"amount":12.50,"currency":{"code":"USD","decimal_places":2},"is_negative":false,"is_zero":false}
// Readers use amount and currency.code and ignore the rest, as the C# reader does. The amount is
// a JSON number written from the decimal's own text, never through a binary float, so eighteen
// significant digits survive in both directions.
impl Serialize for Money {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let amount = RawValue::from_string(self.amount.to_string()).map_err(ser::Error::custom)?;
        let currency = CurrencyWire {
            code: self.currency.to_string(),
            decimal_places: self.currency.decimal_places(),
        };
        let mut wire = serializer.serialize_struct("Money", 4)?;
        wire.serialize_field("amount", &amount)?;
        wire.serialize_field("currency", &currency)?;
        wire.serialize_field("is_negative", &self.is_negative())?;
        wire.serialize_field("is_zero", &self.is_zero())?;
        wire.end()
    }
}

#[derive(Serialize)]
struct CurrencyWire {
    code: String,
    decimal_places: u32,
}

#[derive(Deserialize)]
struct MoneyWire {
    amount: Box<RawValue>,
    currency: CurrencyCodeWire,
}

#[derive(Deserialize)]
struct CurrencyCodeWire {
    code: String,
}

// The amount arrives as raw JSON text, so it must be read straight from a serde_json parser over
// the document. Going through serde_json::Value or a buffered enum first fails loudly here rather
// than rounding the amount through an f64.
impl<'de> Deserialize<'de> for Money {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let wire = MoneyWire::deserialize(deserializer)?;
        let amount = parse_json_number(wire.amount.get()).map_err(de::Error::custom)?;
        let currency = Currency::new(&wire.currency.code).map_err(de::Error::custom)?;
        Ok(Money::new(amount, currency))
    }
}

fn parse_json_number(text: &str) -> Result<Decimal, String> {
    let parsed = if text.contains(['e', 'E']) {
        Decimal::from_scientific(text)
    } else {
        Decimal::from_str_exact(text)
    };
    parsed.map_err(|error| format!("amount {text} is not a decimal JSON number: {error}"))
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use super::*;

    fn usd(amount: &str) -> Money {
        Money::new(Decimal::from_str(amount).unwrap(), Currency::USD)
    }

    #[test]
    fn currency_codes_are_three_uppercase_letters() {
        assert_eq!(Currency::new("USD"), Ok(Currency::USD));
        for bad in ["usd", "US", "USDX", "U5D", ""] {
            assert!(Currency::new(bad).is_err(), "accepted '{bad}'");
        }
    }

    #[test]
    fn precision_follows_the_shared_table() {
        assert_eq!(Currency::USD.decimal_places(), 2);
        assert_eq!(Currency::JPY.decimal_places(), 0);
        assert_eq!(Currency::new("BHD").unwrap().decimal_places(), 3);
        assert_eq!(Currency::new("CHF").unwrap().decimal_places(), 2);
    }

    #[test]
    fn equality_ignores_scale() {
        assert_eq!(usd("12.5"), usd("12.50"));
    }

    #[test]
    fn multiplication_rounds_half_to_even() {
        assert_eq!(
            usd("1.005").multiplied_by(Decimal::ONE).unwrap(),
            usd("1.00")
        );
        assert_eq!(
            usd("0.125").multiplied_by(Decimal::from(3)).unwrap(),
            usd("0.38")
        );
        assert_eq!(
            usd("0.015").multiplied_by(Decimal::ONE).unwrap(),
            usd("0.02")
        );
    }

    #[test]
    fn mixing_currencies_is_refused() {
        let euros = Money::new(Decimal::ONE, Currency::EUR);
        assert_eq!(
            usd("1").checked_add(&euros),
            Err(MoneyError::CurrencyMismatch {
                left: Currency::USD,
                right: Currency::EUR
            })
        );
    }

    #[test]
    fn the_wire_shape_carries_the_computed_members() {
        let json = serde_json::to_string(&usd("12.50")).unwrap();
        assert_eq!(
            json,
            r#"{"amount":12.50,"currency":{"code":"USD","decimal_places":2},"is_negative":false,"is_zero":false}"#
        );
    }

    #[test]
    fn eighteen_significant_digits_survive_a_round_trip() {
        let text = r#"{"amount":99999999999999.9999,"currency":{"code":"USD"}}"#;
        let money: Money = serde_json::from_str(text).unwrap();
        assert_eq!(money.amount().to_string(), "99999999999999.9999");
        assert!(
            serde_json::to_string(&money)
                .unwrap()
                .contains("\"amount\":99999999999999.9999")
        );
    }

    #[test]
    fn an_amount_written_as_a_string_is_refused() {
        let text = r#"{"amount":"12.50","currency":{"code":"USD"}}"#;
        assert!(serde_json::from_str::<Money>(text).is_err());
    }

    #[test]
    fn an_exponent_amount_reads_exactly() {
        let money: Money =
            serde_json::from_str(r#"{"amount":1.25e2,"currency":{"code":"USD"}}"#).unwrap();
        assert_eq!(money, usd("125"));
    }
}
