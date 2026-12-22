//! A command reads from any body that can produce its record, and its Guids read only in the
//! form C# reads them (ADR 0010).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use kernel::codec::{decode_command, hyphenated, parse_hyphenated};
use kernel::{CodecError, CommandBody};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use uuid::Uuid;

const ID: &str = "4e1c9b72-3a5d-4f80-9c6e-2b7d8a1f5e34";

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
struct Tag {
    #[serde(deserialize_with = "hyphenated")]
    item_id: Uuid,
    label: String,
}

fn tag(item_id: &str) -> Result<Tag, CodecError> {
    let body = serde_json::json!({ "item_id": item_id, "label": "spare" }).to_string();
    decode_command("Tag", body.as_str())
}

#[test]
fn a_hyphenated_guid_reads_in_either_case() {
    let expected = Uuid::parse_str(ID).unwrap();
    assert_eq!(tag(ID).unwrap().item_id, expected);
    assert_eq!(tag(&ID.to_uppercase()).unwrap().item_id, expected);
}

#[test]
fn every_other_guid_form_is_a_malformed_command() {
    let simple = ID.replace('-', "");
    let braced = format!("{{{ID}}}");
    let urn = format!("urn:uuid:{ID}");
    let regrouped = "4e1c9b723-a5d-4f80-9c6e-2b7d8a1f5e34";
    let not_hex = "zzzzzzzz-3a5d-4f80-9c6e-2b7d8a1f5e34";
    for text in [simple.as_str(), &braced, &urn, regrouped, not_hex, "", " "] {
        match tag(text) {
            Err(CodecError::MalformedCommand { command_type, .. }) => {
                assert_eq!(command_type, "Tag");
            }
            other => panic!("'{text}' read as {other:?}"),
        }
    }
}

#[test]
fn a_guid_that_is_not_a_string_is_a_malformed_command() {
    for item_id in [Value::Null, Value::from(7), Value::Array(vec![])] {
        let body = serde_json::json!({ "item_id": item_id, "label": "spare" }).to_string();
        let read: Result<Tag, _> = decode_command("Tag", body.as_str());
        assert!(
            matches!(read, Err(CodecError::MalformedCommand { .. })),
            "{body}"
        );
    }
}

/// A host's own request form: here, a JSON value the host already holds.
struct Held(Value);

impl CommandBody for Held {
    fn read<C: DeserializeOwned>(self, command_type: &str) -> Result<C, CodecError> {
        serde_json::from_value(self.0).map_err(|source| CodecError::MalformedCommand {
            command_type: command_type.to_owned(),
            source,
        })
    }
}

#[test]
fn a_command_reads_from_a_host_s_own_body() {
    let held = Held(serde_json::json!({ "item_id": ID, "label": "spare" }));
    let read: Tag = decode_command("Tag", held).unwrap();
    assert_eq!(
        read,
        Tag {
            item_id: Uuid::parse_str(ID).unwrap(),
            label: "spare".to_owned(),
        }
    );
}

#[test]
fn text_reads_as_a_guid_by_the_same_rule() {
    let expected = Uuid::parse_str(ID).unwrap();
    assert_eq!(parse_hyphenated(ID), Some(expected));
    assert_eq!(parse_hyphenated(&ID.to_uppercase()), Some(expected));
    let simple = ID.replace('-', "");
    let braced = format!("{{{ID}}}");
    let urn = format!("urn:uuid:{ID}");
    let padded = format!(" {ID} ");
    let regrouped = "4e1c9b723-a5d-4f80-9c6e-2b7d8a1f5e34";
    let not_hex = "zzzzzzzz-3a5d-4f80-9c6e-2b7d8a1f5e34";
    for text in [
        simple.as_str(),
        &braced,
        &urn,
        &padded,
        regrouped,
        not_hex,
        "",
        " ",
    ] {
        assert_eq!(parse_hyphenated(text), None, "'{text}' read as a Guid");
    }
}
