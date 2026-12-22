//! What a `JSONB` column keeps of the JSON it is given, as PostgreSQL prints it back.
//!
//! PostgreSQL parses the text into its binary form and forgets the text: its spacing, the order
//! of each object's members, which of a repeated member's values came first, the escapes a
//! string was written with, and a number's exponent. What it prints is that binary form, the
//! same text for every writer that stored the same value, so it is the text both editions'
//! tables compare by.

use std::fmt::Write as _;

use serde::de::{Deserialize, Deserializer, MapAccess, Visitor};
use serde_json::value::RawValue;

use super::ColumnError;

// `NUMERIC` holds 131072 digits before the point and 16383 after, and its parser refuses an
// exponent past half of `i32::MAX` before it looks at the digits.
const MAX_INTEGER_DIGITS: usize = 131_072;
const MAX_SCALE: i64 = 16_383;
const MAX_EXPONENT: i64 = 1_073_741_823;

/// The text PostgreSQL prints for `json` stored in a `JSONB` column. Each object's members come
/// shorter name first, then in byte order, and a member named twice keeps its last value. Items
/// are separated by `", "` and a name from its value by `": "`. A number prints as `NUMERIC`
/// prints it: its digits at their scale, no exponent, and no sign on zero. A string escapes only
/// a quote, a backslash and the control characters; everything else is written as itself.
///
/// The column refuses what PostgreSQL refuses: text that is not one JSON value, a string that
/// holds `\u0000`, and a number `NUMERIC` cannot hold.
pub fn jsonb(json: &str) -> Result<String, ColumnError> {
    let value: &RawValue = serde_json::from_str(json).map_err(refused)?;
    let mut text = String::with_capacity(json.len());
    write_value(value, &mut text)?;
    Ok(text)
}

fn refused(error: impl std::fmt::Display) -> ColumnError {
    ColumnError::Jsonb {
        reason: error.to_string(),
    }
}

fn write_value(value: &RawValue, out: &mut String) -> Result<(), ColumnError> {
    let text = value.get();
    match text.as_bytes().first() {
        Some(b'{') => write_object(text, out),
        Some(b'[') => write_array(text, out),
        Some(b'"') => {
            let string: String = serde_json::from_str(text).map_err(refused)?;
            write_string(&string, out)
        }
        Some(b't' | b'f' | b'n') => {
            out.push_str(text);
            Ok(())
        }
        _ => write_number(text, out),
    }
}

fn write_object(text: &str, out: &mut String) -> Result<(), ColumnError> {
    let Members(written) = serde_json::from_str(text).map_err(refused)?;
    // A later value for a name replaces the earlier one, where the earlier one stood; the order
    // it stood in is then forgotten by the sort.
    let mut members: Vec<(String, &RawValue)> = Vec::with_capacity(written.len());
    for (name, value) in written {
        match members.iter_mut().find(|(kept, _)| *kept == name) {
            Some(member) => member.1 = value,
            None => members.push((name, value)),
        }
    }
    members.sort_by(|(left, _), (right, _)| {
        left.len()
            .cmp(&right.len())
            .then_with(|| left.as_bytes().cmp(right.as_bytes()))
    });
    out.push('{');
    for (index, (name, value)) in members.iter().enumerate() {
        if index > 0 {
            out.push_str(", ");
        }
        write_string(name, out)?;
        out.push_str(": ");
        write_value(value, out)?;
    }
    out.push('}');
    Ok(())
}

fn write_array(text: &str, out: &mut String) -> Result<(), ColumnError> {
    let items: Vec<&RawValue> = serde_json::from_str(text).map_err(refused)?;
    out.push('[');
    for (index, item) in items.iter().enumerate() {
        if index > 0 {
            out.push_str(", ");
        }
        write_value(item, out)?;
    }
    out.push(']');
    Ok(())
}

// PostgreSQL's escape_json: the five short escapes, every other control character as \u and four
// lowercase hex digits, and nothing else escaped, the solidus and DEL included.
fn write_string(string: &str, out: &mut String) -> Result<(), ColumnError> {
    if string.contains('\0') {
        return Err(ColumnError::Jsonb {
            reason: "unsupported Unicode escape sequence: \\u0000 cannot be converted to text"
                .to_owned(),
        });
    }
    out.push('"');
    for character in string.chars() {
        match character {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            control if control < ' ' => {
                let _ = write!(out, "\\u{:04x}", u32::from(control));
            }
            other => out.push(other),
        }
    }
    out.push('"');
    Ok(())
}

// NUMERIC's parse and print: the exponent moves the point and takes places off the scale, never
// below zero; the digits print at that scale with no exponent; and zero has no sign.
fn write_number(text: &str, out: &mut String) -> Result<(), ColumnError> {
    let overflow = || ColumnError::Jsonb {
        reason: format!("{text} overflows NUMERIC"),
    };
    let (negative, unsigned) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text),
    };
    let (mantissa, exponent) = match unsigned.split_once(['e', 'E']) {
        Some((mantissa, exponent)) => {
            let exponent: i64 = exponent.parse().map_err(|_| overflow())?;
            if exponent.abs() > MAX_EXPONENT {
                return Err(overflow());
            }
            (mantissa, exponent)
        }
        None => (unsigned, 0),
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digits = [whole, fraction].concat();
    let length = digits.len() as i64;
    // Where the point falls among the digits once the exponent has moved it, and how many places
    // print after it.
    let point = whole.len() as i64 + exponent;
    let scale = (length - point).max(0);
    let first_significant = digits.bytes().position(|digit| digit != b'0');
    if let Some(first) = first_significant
        && point - first as i64 > MAX_INTEGER_DIGITS as i64
    {
        return Err(overflow());
    }
    if scale > MAX_SCALE {
        return Err(overflow());
    }
    if negative && first_significant.is_some() {
        out.push('-');
    }
    match first_significant {
        Some(first) if (first as i64) < point => {
            let present = point.min(length) as usize;
            out.push_str(&digits[first..present]);
            for _ in present as i64..point {
                out.push('0');
            }
        }
        _ => out.push('0'),
    }
    if scale > 0 {
        out.push('.');
        for index in point..point + scale {
            let digit = usize::try_from(index)
                .ok()
                .and_then(|index| digits.as_bytes().get(index))
                .map_or('0', |digit| char::from(*digit));
            out.push(digit);
        }
    }
    Ok(())
}

// An object's members in the order written, a repeated name kept for the caller to resolve.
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
                let mut members = Vec::new();
                while let Some(member) = map.next_entry::<String, &'de RawValue>()? {
                    members.push(member);
                }
                Ok(Members(members))
            }
        }

        deserializer.deserialize_map(MembersVisitor)
    }
}

#[cfg(test)]
mod tests {
    #![allow(
        clippy::unwrap_used,
        reason = "test code: a broken assumption should fail the test at the line that made it"
    )]

    use super::*;

    #[test]
    fn members_come_shorter_name_first_then_in_byte_order() {
        assert_eq!(
            jsonb(r#"{"order_id":"a","sku":"b","Zeta":1,"alpha":2,"id":3}"#).unwrap(),
            r#"{"id": 3, "sku": "b", "Zeta": 1, "alpha": 2, "order_id": "a"}"#
        );
    }

    #[test]
    fn a_name_written_twice_keeps_its_last_value() {
        assert_eq!(
            jsonb(r#"{"a":1,"b":2,"a":3}"#).unwrap(),
            r#"{"a": 3, "b": 2}"#
        );
    }

    #[test]
    fn nested_values_and_empty_ones_print_with_their_separators() {
        assert_eq!(
            jsonb(r#" { "lines" : [ {"sku":"S","qty":2} , [] , {} ], "ok":true, "none":null } "#)
                .unwrap(),
            r#"{"ok": true, "none": null, "lines": [{"qty": 2, "sku": "S"}, [], {}]}"#
        );
    }

    #[test]
    fn a_number_prints_at_its_scale_without_an_exponent() {
        for (written, printed) in [
            ("12.50", "12.50"),
            ("0", "0"),
            ("-0", "0"),
            ("-0.00", "0.00"),
            ("1e2", "100"),
            ("1.5E1", "15"),
            ("1.55e1", "15.5"),
            ("100e-2", "1.00"),
            ("0.001e2", "0.1"),
            ("-2.5e-3", "-0.0025"),
            ("1e+3", "1000"),
            ("0e5", "0"),
            (
                "123456789012345678901234567890",
                "123456789012345678901234567890",
            ),
        ] {
            assert_eq!(jsonb(written).unwrap(), printed, "{written}");
        }
    }

    #[test]
    fn a_number_numeric_cannot_hold_is_refused() {
        for written in [
            "1e131072",
            "1e-16384",
            "0e1073741824",
            "1e99999999999999999999",
        ] {
            assert!(
                matches!(jsonb(written), Err(ColumnError::Jsonb { .. })),
                "{written}"
            );
        }
        assert_eq!(jsonb("1e-16383").unwrap().len(), 16_385);
        assert_eq!(jsonb("0e1073741823").unwrap(), "0");
    }

    #[test]
    fn a_string_escapes_only_what_json_requires() {
        assert_eq!(
            jsonb(r#""q\" b\\ s\/ \b\f\n\r\t \u0001\u001f \u007f é \u00e9 😀""#).unwrap(),
            "\"q\\\" b\\\\ s/ \\b\\f\\n\\r\\t \\u0001\\u001f \u{7f} é é 😀\""
        );
    }

    #[test]
    fn a_nul_anywhere_is_refused() {
        for written in [r#""a\u0000b""#, r#"{"a\u0000":1}"#, r#"[1,"\u0000"]"#] {
            assert!(
                matches!(jsonb(written), Err(ColumnError::Jsonb { .. })),
                "{written}"
            );
        }
    }

    #[test]
    fn text_that_is_not_one_json_value_is_refused() {
        for written in ["", "{", "[1,]", "01", "1 2", r#"{"a":1,}"#, "\"\\ud83d\""] {
            assert!(
                matches!(jsonb(written), Err(ColumnError::Jsonb { .. })),
                "{written}"
            );
        }
    }
}
