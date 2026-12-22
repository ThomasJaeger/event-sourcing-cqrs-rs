//! A request payload read as ASP.NET Core's web defaults read one into a C# record: each member
//! matched to a field by its name without regard to ASCII case, and a member the type does not
//! have ignored.
//!
//! The command types derive their readers for the stored form, snake_case and exact. [`WebJson`]
//! presents a request's camelCase members to those same readers under the field names they
//! expect, so one type reads both forms and the request form needs no second set of types. A
//! field's request name is its stored name without the underscores, which is the C# property's
//! camelCase name read without regard to case.

use serde::de::value::{BorrowedStrDeserializer, StringDeserializer};
use serde::de::{
    self, DeserializeOwned, DeserializeSeed, Deserializer, MapAccess, SeqAccess, Visitor,
};
use serde_json::value::RawValue;

use kernel::{CodecError, CommandBody};

use crate::body;

/// serde_json's name for the newtype through which a `RawValue` asks for its own text.
const RAW_VALUE_TOKEN: &str = "$serde_json::private::RawValue";

/// A command's payload as a client sent it.
#[derive(Clone, Copy, Debug)]
pub(crate) struct WebBody<'a>(pub(crate) &'a RawValue);

impl CommandBody for WebBody<'_> {
    fn read<C: DeserializeOwned>(self, command_type: &str) -> Result<C, CodecError> {
        C::deserialize(WebJson(self.0)).map_err(|source| CodecError::MalformedCommand {
            command_type: command_type.to_owned(),
            source,
        })
    }
}

/// Reads a value from one JSON document the way [`WebBody`] reads a command.
pub(crate) fn read<'de, T: serde::Deserialize<'de>>(
    value: &'de RawValue,
) -> Result<T, serde_json::Error> {
    T::deserialize(WebJson(value))
}

/// One JSON value, read with a request's member rules. Objects and arrays are walked here so
/// that the rules reach every nested record; every other value is read by serde_json itself.
#[derive(Clone, Copy, Debug)]
struct WebJson<'de>(&'de RawValue);

impl<'de> WebJson<'de> {
    fn text(self) -> &'de str {
        self.0.get()
    }

    fn is(self, first: u8) -> bool {
        self.text().as_bytes().first() == Some(&first)
    }

    /// Reads the value with serde_json, as a document of its own.
    fn read_plain<V>(
        self,
        read: impl FnOnce(
            &mut serde_json::Deserializer<serde_json::de::StrRead<'de>>,
        ) -> Result<V, serde_json::Error>,
    ) -> Result<V, serde_json::Error> {
        let mut deserializer = serde_json::Deserializer::from_str(self.text());
        let value = read(&mut deserializer)?;
        deserializer.end()?;
        Ok(value)
    }

    fn elements(self) -> Result<Vec<&'de RawValue>, serde_json::Error> {
        serde_json::from_str(self.text())
    }

    fn unexpected(self) -> de::Unexpected<'static> {
        match self.text().as_bytes().first() {
            Some(b'[') => de::Unexpected::Seq,
            Some(b'"') => de::Unexpected::Other("a string"),
            Some(b'n') => de::Unexpected::Unit,
            Some(b't' | b'f') => de::Unexpected::Other("a boolean"),
            _ => de::Unexpected::Other("a number"),
        }
    }
}

/// True when a member named `member` is the field stored as `field`: the field's name without
/// its underscores, letter for letter without regard to ASCII case. No other letter folds, as
/// .NET's ordinal comparison folds none.
fn names(member: &str, field: &str) -> bool {
    let mut stored = field.bytes().filter(|&byte| byte != b'_');
    member.bytes().all(|byte| {
        stored
            .next()
            .is_some_and(|letter| letter.eq_ignore_ascii_case(&byte))
    }) && stored.next().is_none()
}

impl<'de> Deserializer<'de> for WebJson<'de> {
    type Error = serde_json::Error;

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        if self.is(b'{') {
            return self.deserialize_map(visitor);
        }
        if self.is(b'[') {
            return self.deserialize_seq(visitor);
        }
        self.read_plain(|plain| plain.deserialize_any(visitor))
    }

    /// Every member the type has, under the name it is stored by, in document order. A member it
    /// does not have is not presented, so a reader that denies unknown members still ignores it.
    /// A member presented twice is refused by the reader as a duplicate field.
    fn deserialize_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        if !self.is(b'{') {
            return Err(de::Error::invalid_type(self.unexpected(), &visitor));
        }
        let matched = body::members(self.text())?
            .into_iter()
            .filter_map(|(member, value)| {
                fields
                    .iter()
                    .find(|field| names(&member, field))
                    .map(|&field| (field, value))
            })
            .collect::<Vec<_>>();
        visitor.visit_map(Fields {
            members: matched.into_iter(),
            value: None,
        })
    }

    fn deserialize_map<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        if !self.is(b'{') {
            return Err(de::Error::invalid_type(self.unexpected(), &visitor));
        }
        visitor.visit_map(Members {
            members: body::members(self.text())?.into_iter(),
            value: None,
        })
    }

    fn deserialize_seq<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        if !self.is(b'[') {
            return Err(de::Error::invalid_type(self.unexpected(), &visitor));
        }
        visitor.visit_seq(Elements(self.elements()?.into_iter()))
    }

    fn deserialize_tuple<V: Visitor<'de>>(
        self,
        _len: usize,
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        self.deserialize_seq(visitor)
    }

    fn deserialize_tuple_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        _len: usize,
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        self.deserialize_seq(visitor)
    }

    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        if self.text() == "null" {
            visitor.visit_none()
        } else {
            visitor.visit_some(self)
        }
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        name: &'static str,
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        if name == RAW_VALUE_TOKEN {
            return self.read_plain(|plain| plain.deserialize_newtype_struct(name, visitor));
        }
        visitor.visit_newtype_struct(self)
    }

    fn deserialize_enum<V: Visitor<'de>>(
        self,
        name: &'static str,
        variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        self.read_plain(|plain| plain.deserialize_enum(name, variants, visitor))
    }

    fn deserialize_ignored_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        visitor.visit_unit()
    }

    fn deserialize_bool<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        self.read_plain(|plain| plain.deserialize_bool(visitor))
    }

    fn deserialize_i8<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        self.read_plain(|plain| plain.deserialize_i8(visitor))
    }

    fn deserialize_i16<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        self.read_plain(|plain| plain.deserialize_i16(visitor))
    }

    fn deserialize_i32<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        self.read_plain(|plain| plain.deserialize_i32(visitor))
    }

    fn deserialize_i64<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        self.read_plain(|plain| plain.deserialize_i64(visitor))
    }

    fn deserialize_i128<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        self.read_plain(|plain| plain.deserialize_i128(visitor))
    }

    fn deserialize_u8<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        self.read_plain(|plain| plain.deserialize_u8(visitor))
    }

    fn deserialize_u16<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        self.read_plain(|plain| plain.deserialize_u16(visitor))
    }

    fn deserialize_u32<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        self.read_plain(|plain| plain.deserialize_u32(visitor))
    }

    fn deserialize_u64<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        self.read_plain(|plain| plain.deserialize_u64(visitor))
    }

    fn deserialize_u128<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        self.read_plain(|plain| plain.deserialize_u128(visitor))
    }

    fn deserialize_f32<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        self.read_plain(|plain| plain.deserialize_f32(visitor))
    }

    fn deserialize_f64<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        self.read_plain(|plain| plain.deserialize_f64(visitor))
    }

    fn deserialize_char<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        self.read_plain(|plain| plain.deserialize_char(visitor))
    }

    fn deserialize_str<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        self.read_plain(|plain| plain.deserialize_str(visitor))
    }

    fn deserialize_string<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        self.read_plain(|plain| plain.deserialize_string(visitor))
    }

    fn deserialize_bytes<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        self.read_plain(|plain| plain.deserialize_bytes(visitor))
    }

    fn deserialize_byte_buf<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        self.read_plain(|plain| plain.deserialize_byte_buf(visitor))
    }

    fn deserialize_unit<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        self.read_plain(|plain| plain.deserialize_unit(visitor))
    }

    fn deserialize_unit_struct<V: Visitor<'de>>(
        self,
        name: &'static str,
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        self.read_plain(|plain| plain.deserialize_unit_struct(name, visitor))
    }

    fn deserialize_identifier<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        self.read_plain(|plain| plain.deserialize_identifier(visitor))
    }
}

/// A record's matched members, each under its stored field name.
struct Fields<'de> {
    members: std::vec::IntoIter<(&'static str, &'de RawValue)>,
    value: Option<&'de RawValue>,
}

impl<'de> MapAccess<'de> for Fields<'de> {
    type Error = serde_json::Error;

    fn next_key_seed<K: DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> Result<Option<K::Value>, Self::Error> {
        let Some((field, value)) = self.members.next() else {
            return Ok(None);
        };
        self.value = Some(value);
        seed.deserialize(BorrowedStrDeserializer::new(field))
            .map(Some)
    }

    fn next_value_seed<V: DeserializeSeed<'de>>(
        &mut self,
        seed: V,
    ) -> Result<V::Value, Self::Error> {
        let value = self
            .value
            .take()
            .ok_or_else(|| de::Error::custom("a member's value was read before its name"))?;
        seed.deserialize(WebJson(value))
    }
}

/// Every member of an object read as a map, under the name it was sent by.
struct Members<'de> {
    members: std::vec::IntoIter<(String, &'de RawValue)>,
    value: Option<&'de RawValue>,
}

impl<'de> MapAccess<'de> for Members<'de> {
    type Error = serde_json::Error;

    fn next_key_seed<K: DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> Result<Option<K::Value>, Self::Error> {
        let Some((member, value)) = self.members.next() else {
            return Ok(None);
        };
        self.value = Some(value);
        seed.deserialize(StringDeserializer::new(member)).map(Some)
    }

    fn next_value_seed<V: DeserializeSeed<'de>>(
        &mut self,
        seed: V,
    ) -> Result<V::Value, Self::Error> {
        let value = self
            .value
            .take()
            .ok_or_else(|| de::Error::custom("a member's value was read before its name"))?;
        seed.deserialize(WebJson(value))
    }
}

/// An array's elements, each read with the same rules.
struct Elements<'de>(std::vec::IntoIter<&'de RawValue>);

impl<'de> SeqAccess<'de> for Elements<'de> {
    type Error = serde_json::Error;

    fn next_element_seed<T: DeserializeSeed<'de>>(
        &mut self,
        seed: T,
    ) -> Result<Option<T::Value>, Self::Error> {
        self.0
            .next()
            .map(|element| seed.deserialize(WebJson(element)))
            .transpose()
    }

    fn size_hint(&self) -> Option<usize> {
        Some(self.0.len())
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
    use std::collections::BTreeMap;

    use serde::Deserialize;

    use super::*;

    #[derive(Debug, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Line {
        line_id: u32,
        unit_price: Price,
        notes: Vec<Note>,
        gift: Option<Note>,
    }

    #[derive(Debug, Deserialize)]
    struct Price {
        amount: Box<RawValue>,
        currency_code: String,
    }

    #[derive(Debug, Deserialize, PartialEq)]
    struct Note {
        text: String,
    }

    #[derive(Debug, Deserialize, PartialEq)]
    struct Wrapped(Note);

    fn raw(text: &str) -> &RawValue {
        serde_json::from_str(text).unwrap()
    }

    #[test]
    fn a_member_matches_its_field_by_name_without_underscores_or_ascii_case() {
        assert!(names("lineId", "line_id"));
        assert!(names("LINEID", "line_id"));
        assert!(names("lineid", "line_id"));
        assert!(!names("line_id", "line_id"));
        assert!(!names("lineIdx", "line_id"));
        assert!(!names("lineI", "line_id"));
        assert!(
            !names("\u{131}d", "id"),
            "the dotless i folds onto no ASCII letter"
        );
        assert!(
            !names("\u{17f}ku", "sku"),
            "the long s folds onto no ASCII letter"
        );
        assert!(!names("", "id"));
    }

    #[test]
    fn records_read_through_every_level_and_ignore_members_they_lack() {
        let text = r#"{"LineId":7,"extra":{"x":1},"UNITPRICE":{"Amount":12.50,"currencyCode":"USD","isZero":false},
            "notes":[{"TEXT":"a"},{"text":"b","more":1}],"gift":{"Text":"c"}}"#;
        let line: Line = read(raw(text)).unwrap();
        assert_eq!(line.line_id, 7);
        assert_eq!(
            line.unit_price.amount.get(),
            "12.50",
            "a raw amount keeps its text"
        );
        assert_eq!(line.unit_price.currency_code, "USD");
        assert_eq!(
            line.notes,
            vec![Note { text: "a".into() }, Note { text: "b".into() }]
        );
        assert_eq!(line.gift, Some(Note { text: "c".into() }));

        let without_gift: Line = read(raw(
            r#"{"lineId":1,"unitPrice":{"amount":1,"currencyCode":"EUR"},"notes":[],"gift":null}"#,
        ))
        .unwrap();
        assert_eq!(without_gift.gift, None);
        let wrapped: Wrapped = read(raw(r#"{"Text":"w"}"#)).unwrap();
        assert_eq!(wrapped, Wrapped(Note { text: "w".into() }));
    }

    #[test]
    fn a_member_named_twice_in_any_case_is_refused() {
        let error = read::<Note>(raw(r#"{"text":"a","TEXT":"b"}"#)).unwrap_err();
        assert!(error.to_string().contains("duplicate field"), "{error}");
        // Members the record lacks are not its concern.
        let note: Note = read(raw(r#"{"text":"a","x":1,"X":2}"#)).unwrap();
        assert_eq!(note.text, "a");
    }

    #[test]
    fn a_record_reads_only_from_an_object() {
        for text in [r#"["a"]"#, r#""a""#, "null", "1", "true"] {
            assert!(
                read::<Note>(raw(text)).is_err(),
                "read a record from {text}"
            );
        }
        assert!(read::<Vec<Note>>(raw(r#"{"text":"a"}"#)).is_err());
        assert!(
            read::<Note>(raw("{}")).is_err(),
            "a missing member is an error"
        );
    }

    #[test]
    fn values_read_as_serde_json_reads_them() {
        assert!(read::<i32>(raw("1.5")).is_err());
        assert!(read::<i32>(raw("2147483648")).is_err());
        assert!(read::<i32>(raw(r#""5""#)).is_err());
        assert_eq!(read::<i32>(raw("-7")).unwrap(), -7);
        assert!(read::<String>(raw("null")).is_err());
        assert_eq!(read::<Option<i32>>(raw("null")).unwrap(), None);
        assert_eq!(read::<String>(raw(r#""\u0041b""#)).unwrap(), "Ab");
        let map: BTreeMap<String, Note> = read(raw(r#"{"k":{"TEXT":"v"}}"#)).unwrap();
        assert_eq!(map["k"].text, "v");
        let any: serde_json::Value = read(raw(r#"{"a":[1,{"b":null}]}"#)).unwrap();
        assert_eq!(any, serde_json::json!({"a": [1, {"b": null}]}));
    }

    #[test]
    fn a_command_body_reads_into_a_codec_error_naming_the_type() {
        let error = WebBody(raw(r#"{"text":5}"#))
            .read::<Note>("Annotate")
            .unwrap_err();
        assert!(
            matches!(&error, CodecError::MalformedCommand { command_type, .. } if command_type == "Annotate"),
            "{error:?}"
        );
    }
}
