//! The request fingerprint a keyed command is bound to, byte for byte the C# `CommandFingerprint`
//! (version 1), so either implementation recognizes a retry the other first ran (ADR 0008).
//!
//! C# hashes a JSON array of four values: the actor id, the authorization mode as a number, the
//! command's .NET type name, and the command serialized with System.Text.Json's defaults. Those
//! defaults name members in PascalCase, write a decimal without trailing zeros (`G29`), and escape
//! every character outside printable ASCII, and the HTML-sensitive ones inside it, as `\uXXXX`.
//! C# then sorts every object's members by ordinal name and leaves out the members Money and
//! Currency derive: `IsNegative`, `IsZero` and `DecimalPlaces`.
//!
//! Rust rebuilds that body from the command's stored form, the snake_case JSON its codec writes.
//! Numbers are read as their text, never as floating point, so no digit is lost.

use std::fmt::Write as _;
use std::str::FromStr;

use rust_decimal::Decimal;
use serde::de::{self, Deserialize, Deserializer, MapAccess, Visitor};
use serde_json::value::RawValue;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::AuthorizationMode;

/// The stored form could not be read as a command body.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("a command's stored form cannot be fingerprinted: {reason}")]
pub struct FingerprintError {
    reason: String,
}

impl FingerprintError {
    fn new(reason: impl Into<String>) -> Self {
        Self {
            reason: reason.into(),
        }
    }
}

/// The fingerprint C# binds a key to: `v1:` and the upper-case hex SHA-256 of
/// [`canonical_input`].
pub fn fingerprint(
    actor_id: Uuid,
    mode: AuthorizationMode,
    type_name: &str,
    stored: &str,
) -> Result<String, FingerprintError> {
    let input = canonical_input(actor_id, mode, type_name, stored)?;
    let digest = Sha256::digest(input.as_bytes());
    let mut text = String::with_capacity(3 + 2 * digest.len());
    text.push_str("v1:");
    for byte in digest {
        // Writing to a String cannot fail.
        let _ = write!(text, "{byte:02X}");
    }
    Ok(text)
}

/// The exact text C# hashes: `[actor, mode, type name, body]`, compact, the body canonical.
pub fn canonical_input(
    actor_id: Uuid,
    mode: AuthorizationMode,
    type_name: &str,
    stored: &str,
) -> Result<String, FingerprintError> {
    let body: &RawValue = serde_json::from_str(stored)
        .map_err(|error| FingerprintError::new(format!("not JSON: {error}")))?;
    let mut out = String::with_capacity(stored.len() + 128);
    out.push('[');
    write_string(&actor_id.hyphenated().to_string(), &mut out);
    let _ = write!(out, ",{},", mode.code());
    write_string(type_name, &mut out);
    out.push(',');
    write_value(body, &mut out)?;
    out.push(']');
    Ok(out)
}

fn write_value(value: &RawValue, out: &mut String) -> Result<(), FingerprintError> {
    let text = value.get();
    match text.as_bytes().first() {
        Some(b'{') => write_object(text, out),
        Some(b'[') => {
            let items: Vec<&RawValue> = serde_json::from_str(text)
                .map_err(|error| FingerprintError::new(error.to_string()))?;
            out.push('[');
            for (index, item) in items.into_iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                write_value(item, out)?;
            }
            out.push(']');
            Ok(())
        }
        Some(b'"') => {
            let string: String = serde_json::from_str(text)
                .map_err(|error| FingerprintError::new(error.to_string()))?;
            write_string(&string, out);
            Ok(())
        }
        Some(b't' | b'f' | b'n') => {
            out.push_str(text);
            Ok(())
        }
        Some(_) => write_number(text, out),
        None => Err(FingerprintError::new("an empty value")),
    }
}

// The stored shapes of Money and Currency, whose derived members C# leaves out of the body. A
// command's own field with one of these names is kept: only the whole shape marks the type.
const MONEY: [&str; 4] = ["amount", "currency", "is_negative", "is_zero"];
const MONEY_DERIVED: [&str; 2] = ["is_negative", "is_zero"];
const CURRENCY: [&str; 2] = ["code", "decimal_places"];
const CURRENCY_DERIVED: [&str; 1] = ["decimal_places"];

fn write_object(text: &str, out: &mut String) -> Result<(), FingerprintError> {
    let Members(members) =
        serde_json::from_str(text).map_err(|error| FingerprintError::new(error.to_string()))?;
    let derived: &[&str] = if has_exactly(&members, &MONEY) {
        &MONEY_DERIVED
    } else if has_exactly(&members, &CURRENCY) {
        &CURRENCY_DERIVED
    } else {
        &[]
    };
    let mut named: Vec<(String, &RawValue)> = members
        .into_iter()
        .filter(|(name, _)| !derived.contains(&name.as_str()))
        .map(|(name, value)| (pascal_case(&name), value))
        .collect();
    // StringComparer.Ordinal compares UTF-16 code units.
    named.sort_by(|(left, _), (right, _)| left.encode_utf16().cmp(right.encode_utf16()));
    out.push('{');
    for (index, (name, value)) in named.into_iter().enumerate() {
        if index > 0 {
            out.push(',');
        }
        write_string(&name, out);
        out.push(':');
        write_value(value, out)?;
    }
    out.push('}');
    Ok(())
}

fn has_exactly(members: &[(String, &RawValue)], names: &[&str]) -> bool {
    members.len() == names.len()
        && names
            .iter()
            .all(|name| members.iter().any(|(n, _)| n == name))
}

// The inverse of System.Text.Json's snake_case_lower policy for the names commands use: each
// word's first letter upper-cased, the underscores dropped.
fn pascal_case(name: &str) -> String {
    name.split('_')
        .map(|word| {
            let mut letters = word.chars();
            letters.next().map_or_else(String::new, |first| {
                first.to_uppercase().chain(letters).collect::<String>()
            })
        })
        .collect()
}

// System.Text.Json's escaping with its default encoder: the short escapes for backslash and five
// control characters, `\uXXXX` in upper-case hex for every other character outside printable
// ASCII and for the HTML-sensitive ones inside it, one escape per UTF-16 unit.
fn write_string(value: &str, out: &mut String) {
    out.push('"');
    for unit in value.encode_utf16() {
        match unit {
            0x08 => out.push_str("\\b"),
            0x09 => out.push_str("\\t"),
            0x0A => out.push_str("\\n"),
            0x0C => out.push_str("\\f"),
            0x0D => out.push_str("\\r"),
            0x5C => out.push_str("\\\\"),
            0x22 | 0x26 | 0x27 | 0x2B | 0x3C | 0x3E | 0x60 => {
                let _ = write!(out, "\\u{unit:04X}");
            }
            0x20..=0x7E => out.push(char::from(unit as u8)),
            _ => {
                let _ = write!(out, "\\u{unit:04X}");
            }
        }
    }
    out.push('"');
}

// A decimal as `ToString("G29")` writes it: no trailing zeros, and scientific notation once the
// exponent falls to -5 or below, as 0.00001 does. An integer reads the same either way.
// `normalize` drops the trailing zeros, and the sign and scale of a zero, so `-0.0000` is `0`.
fn write_number(text: &str, out: &mut String) -> Result<(), FingerprintError> {
    let value = Decimal::from_str(text)
        .map_err(|_| FingerprintError::new(format!("{text} is not a decimal number")))?
        .normalize();
    let digits = value.mantissa().unsigned_abs().to_string();
    let exponent = i64::try_from(digits.len()).unwrap_or(i64::MAX) - 1 - i64::from(value.scale());
    if exponent > -5 {
        let _ = write!(out, "{value}");
        return Ok(());
    }
    if value.is_sign_negative() {
        out.push('-');
    }
    let (lead, rest) = digits.split_at(1);
    out.push_str(lead);
    if !rest.is_empty() {
        out.push('.');
        out.push_str(rest);
    }
    let _ = write!(out, "E-{:02}", -exponent);
    Ok(())
}

// An object's members in the order written, duplicates refused: System.Text.Json would keep both,
// and no stored form this codebase writes has one.
struct Members<'a>(Vec<(String, &'a RawValue)>);

impl<'de: 'a, 'a> Deserialize<'de> for Members<'a> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct MembersVisitor;

        impl<'de> Visitor<'de> for MembersVisitor {
            type Value = Members<'de>;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a JSON object")
            }

            fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
                let mut members: Vec<(String, &'de RawValue)> = Vec::new();
                while let Some((name, value)) = map.next_entry::<String, &'de RawValue>()? {
                    if members.iter().any(|(existing, _)| *existing == name) {
                        return Err(de::Error::custom(format!("duplicate member '{name}'")));
                    }
                    members.push((name, value));
                }
                Ok(Members(members))
            }
        }

        deserializer.deserialize_map(MembersVisitor)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn body(stored: &str) -> String {
        let input =
            canonical_input(Uuid::nil(), AuthorizationMode::Unenforced, "T", stored).unwrap();
        let prefix = "[\"00000000-0000-0000-0000-000000000000\",0,\"T\",";
        input
            .strip_prefix(prefix)
            .and_then(|rest| rest.strip_suffix(']'))
            .unwrap()
            .to_owned()
    }

    #[test]
    fn members_are_pascal_case_in_ordinal_order() {
        assert_eq!(
            body(r#"{"order_id":"a","line_id":"b","issued_by_user_id":"c"}"#),
            r#"{"IssuedByUserId":"c","LineId":"b","OrderId":"a"}"#
        );
    }

    #[test]
    fn money_and_currency_lose_their_derived_members() {
        assert_eq!(
            body(
                r#"{"price":{"amount":37.50,"currency":{"code":"USD","decimal_places":2},"is_negative":false,"is_zero":false}}"#
            ),
            r#"{"Price":{"Amount":37.5,"Currency":{"Code":"USD"}}}"#
        );
        // Only the whole shape is Money: a command's own is_zero stays.
        assert_eq!(
            body(r#"{"amount":1,"is_zero":false}"#),
            r#"{"Amount":1,"IsZero":false}"#
        );
    }

    #[test]
    fn decimals_are_written_as_g29_writes_them() {
        for (stored, written) in [
            ("37.50", "37.5"),
            ("1500", "1500"),
            ("0.0000", "0"),
            ("-0.0000", "0"),
            ("120.5000", "120.5"),
            ("99999999999999.9999", "99999999999999.9999"),
            ("0.0001", "0.0001"),
            ("0.00001", "1E-05"),
            ("-0.000012345", "-1.2345E-05"),
            ("0.0000000000000000000000000001", "1E-28"),
            ("-5", "-5"),
        ] {
            assert_eq!(body(stored), written, "{stored}");
        }
    }

    #[test]
    fn strings_are_escaped_as_the_default_encoder_escapes_them() {
        assert_eq!(
            body(r#""it's \"q\" <a> & b + `c` \\ \n\t\r\b\f\u0001\u007f é 😀 \u2028""#),
            r#""it\u0027s \u0022q\u0022 \u003Ca\u003E \u0026 b \u002B \u0060c\u0060 \\ \n\t\r\b\f\u0001\u007F \u00E9 \uD83D\uDE00 \u2028""#
        );
    }

    #[test]
    fn a_duplicate_member_is_refused() {
        assert!(
            canonical_input(
                Uuid::nil(),
                AuthorizationMode::Unenforced,
                "T",
                r#"{"a":1,"a":2}"#
            )
            .is_err()
        );
    }
}
