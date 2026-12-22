//! JSON text as System.Text.Json writes it, for a store that keeps JSON as text (ADR 0001).
//!
//! PostgreSQL's `jsonb` keeps a value, so the text that reaches it does not matter. SQL Server
//! keeps the text itself, and so do KurrentDB and DynamoDB in the C# reference. A row there holds
//! whatever bytes its writer sent, so the two editions agree on a row only when they send the
//! same bytes.

/// The digits of an escape, in the case C# writes them.
const HEX: &[u8; 16] = b"0123456789ABCDEF";

/// The text System.Text.Json writes for `json` under the C# event store's pinned encoder,
/// `JavaScriptEncoder.Default`: no space between tokens, and inside a string every character
/// outside ASCII, every control character and each of `"&'+<>` and the backtick escaped as an
/// uppercase `\uXXXX`, a character beyond the Basic Multilingual Plane as its UTF-16 surrogate
/// pair. A backspace, tab, line feed, form feed and carriage return keep their short escapes, and
/// a backslash is `\\`.
///
/// Member order and the text of a number are the writer's, and this changes neither: the codecs
/// already write C#'s (ADR 0001). Every stored document comes out ASCII, so no character can be
/// lost to a parameter bound in the wrong encoding.
///
/// `json` must be valid JSON, as every append checks it is. Text that is not comes back changed,
/// never refused. An escaped surrogate with no partner, which C# cannot write at all, keeps its
/// escape, so the value it stands for survives.
pub fn as_system_text_json(json: &str) -> String {
    let mut text = String::with_capacity(json.len() + json.len() / 8);
    let mut chars = json.chars();
    while let Some(character) = chars.next() {
        match character {
            ' ' | '\t' | '\n' | '\r' => {}
            '"' => {
                text.push('"');
                copy_string(&mut chars, &mut text);
            }
            other => text.push(other),
        }
    }
    text
}

/// Rewrites the rest of a string literal whose opening quote is already written, through its
/// closing quote.
fn copy_string(chars: &mut std::str::Chars<'_>, text: &mut String) {
    while let Some(character) = chars.next() {
        match character {
            '"' => {
                text.push('"');
                return;
            }
            '\\' => copy_escape(chars, text),
            other => push_escaped(text, other),
        }
    }
}

/// Reads one escape sequence after its backslash and writes the character it stands for.
fn copy_escape(chars: &mut std::str::Chars<'_>, text: &mut String) {
    let unescaped = match chars.next() {
        Some('b') => '\u{8}',
        Some('f') => '\u{C}',
        Some('n') => '\n',
        Some('r') => '\r',
        Some('t') => '\t',
        Some('u') => match code_unit(chars) {
            Some(unit) => match char::from_u32(u32::from(unit)) {
                Some(character) => character,
                None => match low_surrogate_after(chars, unit) {
                    Some(character) => character,
                    None => {
                        push_unit(text, unit);
                        return;
                    }
                },
            },
            None => return,
        },
        // A quote, a backslash or a solidus stands for itself.
        Some(other) => other,
        None => return,
    };
    push_escaped(text, unescaped);
}

/// The character a high surrogate and the low surrogate escaped right after it stand for. The low
/// surrogate is consumed only when it is there.
fn low_surrogate_after(chars: &mut std::str::Chars<'_>, high: u16) -> Option<char> {
    if !(0xD800..=0xDBFF).contains(&high) {
        return None;
    }
    let mut ahead = chars.clone();
    if ahead.next() != Some('\\') || ahead.next() != Some('u') {
        return None;
    }
    let low = code_unit(&mut ahead)?;
    let character = char::decode_utf16([high, low]).next()?.ok()?;
    *chars = ahead;
    Some(character)
}

/// The four hex digits of a `\u` escape.
fn code_unit(chars: &mut std::str::Chars<'_>) -> Option<u16> {
    let mut unit = 0u16;
    for _ in 0..4 {
        let digit = chars.next()?.to_digit(16)?;
        unit = (unit << 4) | u16::try_from(digit).ok()?;
    }
    Some(unit)
}

fn push_escaped(text: &mut String, character: char) {
    match character {
        '\u{8}' => text.push_str("\\b"),
        '\t' => text.push_str("\\t"),
        '\n' => text.push_str("\\n"),
        '\u{C}' => text.push_str("\\f"),
        '\r' => text.push_str("\\r"),
        '\\' => text.push_str("\\\\"),
        '"' | '&' | '\'' | '+' | '<' | '>' | '`' => push_char_units(text, character),
        ' '..='~' => text.push(character),
        other => push_char_units(text, other),
    }
}

fn push_char_units(text: &mut String, character: char) {
    let mut units = [0u16; 2];
    for unit in character.encode_utf16(&mut units) {
        push_unit(text, *unit);
    }
}

fn push_unit(text: &mut String, unit: u16) {
    text.push_str("\\u");
    for shift in [12, 8, 4, 0] {
        text.push(char::from(HEX[usize::from((unit >> shift) & 0xF)]));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn space_between_tokens_goes_and_space_in_a_string_stays() {
        assert_eq!(
            as_system_text_json("{ \"a b\" : [ 1 ,\n\t2 ] ,\r\n\"c\":null }"),
            r#"{"a b":[1,2],"c":null}"#
        );
    }

    #[test]
    fn numbers_and_literals_keep_their_text() {
        let json = r#"{"amount":12.50,"big":99999999999999.9999,"e":1E+3,"t":true,"f":false}"#;
        assert_eq!(as_system_text_json(json), json);
    }

    #[test]
    fn a_member_name_is_escaped_as_a_value_is() {
        assert_eq!(
            as_system_text_json(r#"{"<k>":"v"}"#),
            r#"{"\u003Ck\u003E":"v"}"#
        );
    }

    #[test]
    fn an_escape_already_in_the_text_is_written_as_csharp_writes_it() {
        assert_eq!(
            as_system_text_json(r#"["\u00e9","\"","\/","\u001f","\u0041"]"#),
            r#"["\u00E9","\u0022","/","\u001F","A"]"#
        );
    }

    #[test]
    fn an_escaped_surrogate_pair_is_one_character_written_as_its_pair() {
        assert_eq!(
            as_system_text_json(r#"["\ud83d\ude80","🚀"]"#),
            r#"["\uD83D\uDE80","\uD83D\uDE80"]"#
        );
    }

    #[test]
    fn a_surrogate_with_no_partner_keeps_its_escape() {
        assert_eq!(
            as_system_text_json(r#"["\ud800x","\udc00","\ud800\u0041"]"#),
            r#"["\uD800x","\uDC00","\uD800A"]"#
        );
    }

    #[test]
    fn text_that_is_not_json_is_changed_but_never_refused() {
        for broken in [
            "\"open",
            "\"\\",
            "\"\\u12",
            "\"\\uZZZZ\"",
            "{\"a\":\"\\q\"}",
        ] {
            let _rewritten = as_system_text_json(broken);
        }
    }
}
