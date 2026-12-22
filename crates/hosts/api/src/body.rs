//! A gated request's body, read as ASP.NET Core's minimal APIs bind one: a JSON media type, then
//! the bytes, then an envelope object with a `type` and a `payload`. A request that fails here is
//! refused with no body, before anything in the envelope is checked.

use serde::de::{Deserialize, Deserializer, MapAccess, Visitor};
use serde_json::value::RawValue;
use std::fmt;

/// The largest body the host reads, Kestrel's default request body limit.
pub(crate) const MAXIMUM_BODY_BYTES: usize = 30_000_000;

/// The deepest nesting of arrays and objects System.Text.Json reads by default.
const MAXIMUM_DEPTH: usize = 64;

const BYTE_ORDER_MARK: &[u8] = b"\xEF\xBB\xBF";

/// Whether a `Content-Type` names JSON this host reads: `application/json`, or any type whose
/// subtype ends in `+json`, its names read without regard to case, with no charset or UTF-8.
///
/// ASP.NET Core reads the same media types and transcodes a body from any charset .NET knows.
/// This edition reads JSON in UTF-8 alone, as RFC 8259 asks of JSON sent between systems, and
/// refuses another charset as a media type it does not support (ADR 0010).
pub(crate) fn is_json_in_utf8(content_type: &str) -> bool {
    let mut text = MediaTypeText(content_type);
    let Some((kind, subtype)) = text.media_type() else {
        return false;
    };
    let json = (kind.eq_ignore_ascii_case("application") && subtype.eq_ignore_ascii_case("json"))
        || subtype
            .rsplit_once('+')
            .is_some_and(|(_, suffix)| suffix.eq_ignore_ascii_case("json"));
    if !json {
        return false;
    }
    loop {
        match text.parameter() {
            Parameter::End => return true,
            Parameter::Malformed => return false,
            Parameter::Empty => {}
            Parameter::Named(name, value) => {
                if name.eq_ignore_ascii_case("charset") && !value.eq_ignore_ascii_case("utf-8") {
                    return false;
                }
            }
        }
    }
}

/// RFC 9110's `media-type`, read a piece at a time.
struct MediaTypeText<'a>(&'a str);

enum Parameter<'a> {
    End,
    Empty,
    Named(&'a str, String),
    Malformed,
}

impl<'a> MediaTypeText<'a> {
    fn media_type(&mut self) -> Option<(&'a str, &'a str)> {
        self.skip_whitespace();
        let kind = self.token()?;
        self.0 = self.0.strip_prefix('/')?;
        let subtype = self.token()?;
        Some((kind, subtype))
    }

    fn parameter(&mut self) -> Parameter<'a> {
        self.skip_whitespace();
        if self.0.is_empty() {
            return Parameter::End;
        }
        let Some(rest) = self.0.strip_prefix(';') else {
            return Parameter::Malformed;
        };
        self.0 = rest;
        self.skip_whitespace();
        if self.0.is_empty() || self.0.starts_with(';') {
            return Parameter::Empty;
        }
        let Some(name) = self.token() else {
            return Parameter::Malformed;
        };
        let Some(rest) = self.0.strip_prefix('=') else {
            return Parameter::Malformed;
        };
        self.0 = rest;
        let value = if self.0.starts_with('"') {
            self.quoted_string()
        } else {
            self.token().map(str::to_owned)
        };
        match value {
            Some(value) => Parameter::Named(name, value),
            None => Parameter::Malformed,
        }
    }

    fn token(&mut self) -> Option<&'a str> {
        let end = self
            .0
            .find(|c: char| !is_token_char(c))
            .unwrap_or(self.0.len());
        let (token, rest) = self.0.split_at(end);
        self.0 = rest;
        (!token.is_empty()).then_some(token)
    }

    /// A quoted string's text, its quoted pairs unescaped.
    fn quoted_string(&mut self) -> Option<String> {
        let mut chars = self.0.char_indices().skip(1);
        let mut value = String::new();
        while let Some((at, c)) = chars.next() {
            match c {
                '"' => {
                    self.0 = &self.0[at + 1..];
                    return Some(value);
                }
                '\\' => value.push(chars.next()?.1),
                _ => value.push(c),
            }
        }
        None
    }

    fn skip_whitespace(&mut self) {
        self.0 = self.0.trim_start_matches([' ', '\t']);
    }
}

/// RFC 9110's `tchar`.
fn is_token_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || "!#$%&'*+-.^_`|~".contains(c)
}

/// The body's JSON text: past one byte order mark, in UTF-8, and nested no deeper than
/// System.Text.Json reads. `None` for a body that does not read.
pub(crate) fn json_text(body: &[u8]) -> Option<&str> {
    let body = body.strip_prefix(BYTE_ORDER_MARK).unwrap_or(body);
    let text = std::str::from_utf8(body).ok()?;
    nests_within(text, MAXIMUM_DEPTH).then_some(text)
}

/// True when no array or object in `text` sits more than `limit` deep. Text that is not JSON may
/// pass; parsing refuses it next.
fn nests_within(text: &str, limit: usize) -> bool {
    let mut depth = 0_usize;
    let mut in_string = false;
    let mut escaped = false;
    for byte in text.bytes() {
        if in_string {
            match byte {
                _ if escaped => escaped = false,
                b'\\' => escaped = true,
                b'"' => in_string = false,
                _ => {}
            }
            continue;
        }
        match byte {
            b'"' => in_string = true,
            b'[' | b'{' => {
                depth += 1;
                if depth > limit {
                    return false;
                }
            }
            b']' | b'}' => depth = depth.saturating_sub(1),
            _ => {}
        }
    }
    true
}

/// A command's or a query's envelope: the type it names and the payload it carries.
#[derive(Debug)]
pub(crate) struct Envelope<'a> {
    /// `None` when the member is left out or null.
    pub(crate) type_name: Option<String>,
    /// `None` when the member is left out or null.
    pub(crate) payload: Option<&'a RawValue>,
}

/// Reads the envelope as C# binds its record: members matched without regard to ASCII case and
/// other members ignored. A type that is neither a string nor null does not read, and neither
/// does a member named twice (ADR 0010). `None` for anything that does not read.
pub(crate) fn envelope(text: &str) -> Option<Envelope<'_>> {
    let mut type_name = None;
    let mut payload = None;
    for (name, value) in members(text).ok()? {
        if name.eq_ignore_ascii_case("type") {
            if type_name.is_some() {
                return None;
            }
            type_name = Some(serde_json::from_str::<Option<String>>(value.get()).ok()?);
        } else if name.eq_ignore_ascii_case("payload") {
            if payload.is_some() {
                return None;
            }
            payload = Some((value.get() != "null").then_some(value));
        }
    }
    Some(Envelope {
        type_name: type_name.flatten(),
        payload: payload.flatten(),
    })
}

/// The members of a JSON object in document order, each value its raw text. Anything but one
/// object is an error.
pub(crate) fn members(text: &str) -> Result<Vec<(String, &RawValue)>, serde_json::Error> {
    serde_json::from_str::<Members<'_>>(text).map(|members| members.0)
}

struct Members<'a>(Vec<(String, &'a RawValue)>);

impl<'de> Deserialize<'de> for Members<'de> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_map(MembersVisitor)
    }
}

struct MembersVisitor;

impl<'de> Visitor<'de> for MembersVisitor {
    type Value = Members<'de>;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a JSON object")
    }

    fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Members<'de>, M::Error> {
        let mut members = Vec::new();
        while let Some(member) = map.next_entry::<String, &'de RawValue>()? {
            members.push(member);
        }
        Ok(Members(members))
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
    use super::*;

    #[test]
    fn json_is_named_by_its_type_or_its_suffix_in_utf8() {
        for json in [
            "application/json",
            "APPLICATION/JSON",
            "application/json; charset=utf-8",
            "application/json;charset=UTF-8",
            "application/json; charset=\"utf-8\"",
            "application/json ; charset=utf-8 ; foo=bar",
            "application/json;",
            "application/json; ; charset=utf-8",
            "application/vnd.commerce+json",
            "application/merge-patch+JSON; charset=utf-8",
            "text/vnd.example+json",
        ] {
            assert!(is_json_in_utf8(json), "refused '{json}'");
        }
        for other in [
            "",
            "text/plain",
            "text/json",
            "application/jsonp",
            "application/json-seq",
            "application/json; charset=utf-16",
            "application/json; charset=klingon",
            "application/json; charset=\"utf-8",
            "application/json; charset",
            "application/json; =utf-8",
            "application/json x",
            "application",
            "/json",
            "application/json, text/plain",
        ] {
            assert!(!is_json_in_utf8(other), "accepted '{other}'");
        }
    }

    #[test]
    fn a_body_reads_past_one_byte_order_mark_in_utf8() {
        assert_eq!(json_text(b"\xEF\xBB\xBF{}"), Some("{}"));
        assert_eq!(json_text(b"{}"), Some("{}"));
        assert_eq!(json_text(b"\xEF\xBB\xBF\xEF\xBB\xBF{}"), Some("\u{feff}{}"));
        assert_eq!(json_text(b"{\"type\":\"\xff\"}"), None);
    }

    #[test]
    fn a_body_nests_at_most_64_levels_deep() {
        let nested = |depth: usize| format!("{}{}", "[".repeat(depth), "]".repeat(depth));
        assert!(json_text(nested(64).as_bytes()).is_some());
        assert!(json_text(nested(65).as_bytes()).is_none());
        // Brackets inside strings, escaped quotes included, are text.
        let quoted = format!("{{\"a\":\"\\\"{}\"}}", "[".repeat(100));
        assert!(json_text(quoted.as_bytes()).is_some());
    }

    #[test]
    fn an_envelope_reads_its_members_without_regard_to_ascii_case() {
        let read =
            envelope(r#"{"TYPE":"PlaceOrder","Payload":{"orderId":1},"extra":[1]}"#).unwrap();
        assert_eq!(read.type_name.as_deref(), Some("PlaceOrder"));
        assert_eq!(read.payload.unwrap().get(), r#"{"orderId":1}"#);

        let empty = envelope(r#"{"type":null,"payload":null}"#).unwrap();
        assert_eq!((empty.type_name, empty.payload.is_none()), (None, true));
        let absent = envelope("{}").unwrap();
        assert_eq!((absent.type_name, absent.payload.is_none()), (None, true));
    }

    #[test]
    fn an_envelope_that_is_not_one_object_of_the_right_types_does_not_read() {
        for body in [
            "",
            "null",
            "[]",
            "\"PlaceOrder\"",
            r#"{"type":7,"payload":{}}"#,
            r#"{"type":"PlaceOrder","payload":{},}"#,
            r#"{"type":"PlaceOrder","payload":{}} {}"#,
            r#"{"type":"PlaceOrder","Type":"DraftOrder","payload":{}}"#,
            r#"{"type":"PlaceOrder","payload":null,"PAYLOAD":{}}"#,
            r#"{"type":"PlaceOrder" /* note */,"payload":{}}"#,
        ] {
            assert!(envelope(body).is_none(), "read '{body}'");
        }
        // The dotless i folds onto no ASCII letter, so this names no type at all.
        let dotless = envelope(r#"{"type":"PlaceOrder","\u0131ype":"DraftOrder"}"#).unwrap();
        assert_eq!(dotless.type_name.as_deref(), Some("PlaceOrder"));
    }
}
